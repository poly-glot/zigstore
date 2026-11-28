const std = @import("std");
const epoll = @import("epoll.zig");
const signal = @import("signal.zig");
const server_config = @import("server_config.zig");

const ServerConfig = server_config.ServerConfig;

const log = std.log.scoped(.run);

fn runReactor(reactor: *epoll.EpollServer) void {
    reactor.run() catch |err| {
        log.err("Reactor error: {}", .{err});
    };
}

/// Optional lifecycle hooks for `run`, letting a consumer wire the reactor set into the store's
/// deferred-response doorbell. `on_reactors_up` fires once, after the reactors exist and before any
/// runs, to register a durability notifier that rings them. `on_reactors_down` fires once, after all
/// reactors have stopped and BEFORE they are freed, to clear that notifier — so a late WAL-flusher
/// or hub fire can never ring a freed reactor.
pub const RunHooks = struct {
    on_reactors_up: ?*const fn (ctx: *anyopaque, reactors: []*epoll.EpollServer) void = null,
    on_reactors_down: ?*const fn (ctx: *anyopaque) void = null,
};

/// Generic server bootstrap: install signal handlers, spawn
/// `max(config.thread_count / 2, 1)` epoll reactors over the opaque `ctx` and
/// `handler`, run the primary reactor on the calling thread, join the rest
/// on shutdown, and then invoke `handler.on_shutdown` once. The `Store` type is threaded through for the caller's benefit;
/// the reactor itself drives only the runtime `handler`.
pub fn run(
    comptime Store: type,
    ctx: *anyopaque,
    handler: epoll.Handler,
    config: ServerConfig,
    hooks: RunHooks,
) !void {
    _ = Store;
    const allocator = std.heap.page_allocator;

    signal.setupSignalHandlers() catch |err| {
        log.err("Failed to setup signal handlers: {}", .{err});
        return err;
    };

    const num_reactors: u32 = @max(config.thread_count / 2, 1);
    log.info("Starting {d} reactor(s)...", .{num_reactors});

    const reactors = try epoll.EpollServer.createMulti(allocator, ctx, handler, config, num_reactors);
    defer {
        for (reactors) |r| r.destroy();
        allocator.free(reactors);
    }

    if (hooks.on_reactors_up) |up| up(ctx, reactors);
    defer if (hooks.on_reactors_down) |down| down(ctx);

    var reactor_threads = try allocator.alloc(std.Thread, num_reactors - 1);
    defer allocator.free(reactor_threads);

    var spawned: usize = 0;
    defer for (reactor_threads[0..spawned]) |t| t.join();
    errdefer for (reactors) |r| r.stop();

    for (reactors[1..], 0..) |r, i| {
        reactor_threads[i] = try std.Thread.spawn(.{}, runReactor, .{r});
        spawned += 1;
    }

    try reactors[0].run();

    for (reactor_threads[0..spawned]) |t| t.join();
    spawned = 0;
    if (handler.on_shutdown) |on_shutdown| on_shutdown(ctx);

    log.info("Shutdown complete.", .{});
}

const sys = @import("sys.zig");
const connection = @import("connection.zig");

/// Turns each spawned reactor's exit into a count a hook can read. A `createMulti` reactor skips
/// `on_shutdown`; switching it on for `reactors[1..]` makes the last act of each reactor thread an
/// increment, and `join` orders that increment before `run`'s hooks, so the count proves the join
/// without any timing. Counting /proc/self/task cannot: a joined thread stays listed there while
/// the kernel finishes its exit. Returns how many reactors had `invokes_shutdown_hook` set before
/// the switch, which must be none: such a reactor would call `on_shutdown` itself.
fn countReactorExits(reactors: []*epoll.EpollServer, on_exit: *const fn (ctx: *anyopaque) void) u32 {
    var invoking: u32 = 0;
    for (reactors) |r| {
        if (r.invokes_shutdown_hook) invoking += 1;
    }
    for (reactors[1..]) |r| {
        r.handler.on_shutdown = on_exit;
        r.invokes_shutdown_hook = true;
    }
    return invoking;
}

const StartupFailureProbe = struct {
    var reactors_spawned: u32 = 0;
    var reactors_exited: std.atomic.Value(u32) = .init(0);
    var reactors_exited_before_free: u32 = 0;

    fn processFrames(_: *anyopaque, _: *connection.Connection) void {}

    fn breakPrimary(_: *anyopaque, reactors: []*epoll.EpollServer) void {
        reactors_spawned = @intCast(reactors.len - 1);
        reactors_exited.store(0, .release);
        _ = countReactorExits(reactors, reactorExited);
        sys.close(reactors[0].epoll_fd);
        reactors[0].epoll_fd = sys.eventfd(0) catch unreachable;
    }

    fn reactorExited(_: *anyopaque) void {
        _ = reactors_exited.fetchAdd(1, .acq_rel);
    }

    fn recordExits(_: *anyopaque) void {
        reactors_exited_before_free = reactors_exited.load(.acquire);
    }
};

test "run stops and joins the reactor threads it started before it frees them on a start-up error" {
    // Goal: when the primary reactor fails at start-up, every spawned reactor thread has exited
    // before `on_reactors_down` and the frees after it. Method: break the primary's epoll fd so
    // its loop fails at once, and count spawned-reactor exits as `on_reactors_down` sees them.
    var ctx: u8 = 0;
    const handler = epoll.Handler{ .process_frames = StartupFailureProbe.processFrames, .header_size = 8 };
    const config = ServerConfig{ .port = 0, .thread_count = 4 };

    try std.testing.expectError(error.InvalidArgument, run(void, &ctx, handler, config, .{
        .on_reactors_up = StartupFailureProbe.breakPrimary,
        .on_reactors_down = StartupFailureProbe.recordExits,
    }));
    try std.testing.expect(StartupFailureProbe.reactors_spawned > 0);
    try std.testing.expectEqual(StartupFailureProbe.reactors_spawned, StartupFailureProbe.reactors_exited_before_free);
}

const ShutdownHookProbe = struct {
    var calls: std.atomic.Value(u32) = .init(0);
    var reactors_spawned: u32 = 0;
    var reactors_invoking_hook: u32 = 0;
    var reactors_exited: std.atomic.Value(u32) = .init(0);
    var reactors_exited_at_hook: u32 = 0;

    fn stopEveryReactor(_: *anyopaque, reactors: []*epoll.EpollServer) void {
        reactors_spawned = @intCast(reactors.len - 1);
        reactors_exited.store(0, .release);
        reactors_invoking_hook = countReactorExits(reactors, reactorExited);
        for (reactors) |r| r.stop();
    }

    fn reactorExited(_: *anyopaque) void {
        _ = reactors_exited.fetchAdd(1, .acq_rel);
    }

    fn onShutdown(_: *anyopaque) void {
        _ = calls.fetchAdd(1, .acq_rel);
        reactors_exited_at_hook = reactors_exited.load(.acquire);
    }
};

test "run invokes on_shutdown exactly once, after every reactor has stopped" {
    // Goal: `on_shutdown` runs once, from `run`, after every spawned reactor thread has exited.
    // Method: stop every reactor as soon as they exist, count spawned-reactor exits, and read
    // the count and the call count from inside `on_shutdown`.
    var ctx: u8 = 0;
    const handler = epoll.Handler{
        .process_frames = StartupFailureProbe.processFrames,
        .header_size = 8,
        .on_shutdown = ShutdownHookProbe.onShutdown,
    };
    const config = ServerConfig{ .port = 0, .thread_count = 6 };

    try run(void, &ctx, handler, config, .{ .on_reactors_up = ShutdownHookProbe.stopEveryReactor });

    try std.testing.expectEqual(@as(u32, 1), ShutdownHookProbe.calls.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), ShutdownHookProbe.reactors_invoking_hook);
    try std.testing.expect(ShutdownHookProbe.reactors_spawned > 0);
    try std.testing.expectEqual(ShutdownHookProbe.reactors_spawned, ShutdownHookProbe.reactors_exited_at_hook);
}
