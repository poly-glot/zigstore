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

fn countThreads() usize {
    var dir = std.Io.Dir.cwd().openDir(std.testing.io, "/proc/self/task", .{ .iterate = true }) catch return 0;
    defer dir.close(std.testing.io);
    var iterator = dir.iterate();
    var count: usize = 0;
    while (iterator.next(std.testing.io) catch null) |_| count += 1;
    return count;
}

/// A thread that `join` has just returned for can still be listed in /proc/self/task while
/// it finishes exiting, so one read can count it. Poll until the count settles on `expected`,
/// for at most about a second, so a reactor that was never stopped or joined still fails.
fn awaitThreadCount(expected: usize) usize {
    var count = countThreads();
    for (0..500) |_| {
        if (count == expected) break;
        std.testing.io.sleep(.fromNanoseconds(2 * std.time.ns_per_ms), .awake) catch {};
        count = countThreads();
    }
    return count;
}

const StartupFailureProbe = struct {
    var threads_before_spawn: usize = 0;
    var threads_before_free: usize = 0;

    fn processFrames(_: *anyopaque, _: *connection.Connection) void {}

    fn breakPrimary(_: *anyopaque, reactors: []*epoll.EpollServer) void {
        threads_before_spawn = countThreads();
        sys.close(reactors[0].epoll_fd);
        reactors[0].epoll_fd = sys.eventfd(0) catch unreachable;
    }

    fn recordThreads(_: *anyopaque) void {
        threads_before_free = awaitThreadCount(threads_before_spawn);
    }
};

test "run stops and joins the reactor threads it started before it frees them on a start-up error" {
    var ctx: u8 = 0;
    const handler = epoll.Handler{ .process_frames = StartupFailureProbe.processFrames, .header_size = 8 };
    const config = ServerConfig{ .port = 0, .thread_count = 4 };

    try std.testing.expectError(error.InvalidArgument, run(void, &ctx, handler, config, .{
        .on_reactors_up = StartupFailureProbe.breakPrimary,
        .on_reactors_down = StartupFailureProbe.recordThreads,
    }));
    try std.testing.expect(StartupFailureProbe.threads_before_spawn > 0);
    try std.testing.expectEqual(StartupFailureProbe.threads_before_spawn, StartupFailureProbe.threads_before_free);
}

const ShutdownHookProbe = struct {
    var calls: std.atomic.Value(u32) = .init(0);
    var threads_before_spawn: usize = 0;
    var threads_at_hook: usize = 0;

    fn stopEveryReactor(_: *anyopaque, reactors: []*epoll.EpollServer) void {
        threads_before_spawn = countThreads();
        for (reactors) |r| r.stop();
    }

    fn onShutdown(_: *anyopaque) void {
        _ = calls.fetchAdd(1, .acq_rel);
        threads_at_hook = awaitThreadCount(threads_before_spawn);
    }
};

test "run invokes on_shutdown exactly once, after every reactor has stopped" {
    var ctx: u8 = 0;
    const handler = epoll.Handler{
        .process_frames = StartupFailureProbe.processFrames,
        .header_size = 8,
        .on_shutdown = ShutdownHookProbe.onShutdown,
    };
    const config = ServerConfig{ .port = 0, .thread_count = 6 };

    try run(void, &ctx, handler, config, .{ .on_reactors_up = ShutdownHookProbe.stopEveryReactor });

    try std.testing.expectEqual(@as(u32, 1), ShutdownHookProbe.calls.load(.acquire));
    try std.testing.expectEqual(ShutdownHookProbe.threads_before_spawn, ShutdownHookProbe.threads_at_hook);
}
