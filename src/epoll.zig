const std = @import("std");
const sys = @import("sys.zig");
const connection = @import("connection.zig");
const signal = @import("signal.zig");
const server_config = @import("server_config.zig");

const ServerConfig = server_config.ServerConfig;

const log = std.log.scoped(.epoll);

pub const MAX_CONNECTIONS = 4096;
const MAX_EVENTS = 64;
const MAX_ACCEPTS_PER_EVENT = 64;
const MAX_RESPONSES_PER_WAKEUP = 16;
const PARKED_POLL_MS: i32 = 25;

/// Connection buffer pairs each reactor reserves at start-up (64 KiB request plus 256 KiB
/// response each, so 80 MiB of address space per reactor). A pair costs resident memory only
/// for the pages its connection has touched, and its release hands those pages back, so a
/// reactor pays for the connections it has open, not for the pool. Fixed per reactor; a
/// reactor whose pool is full evicts its longest-idle connection.
pub const BUFFER_POOL_SIZE: u16 = 256;

const CONNECTION_TIMEOUT_S: i64 = 30;

/// The verdict for a parked connection whose response is staged but withheld pending durability.
pub const ReleaseVerdict = enum {
    /// The gate is not yet satisfied — keep the connection parked.
    wait,
    /// Durability (and quorum, if owed) reached the gate — write the staged response.
    release,
    /// Durability can never reach the gate (a flush failed below it) — close the connection.
    /// The consumer's clients must retry idempotently; the applied entry is not lost, only its ack.
    fail,
};

/// The application-supplied protocol hooks the reactor drives per connection.
///
///   - `process_frames`: decode the connection's buffered request bytes and
///     write framed responses, setting `conn.response_len`. In deferred-response
///     mode it also sets `conn.gate_durable_seq` (and `gate_quorum_seq`) non-zero
///     to have the reactor withhold the response until `release_check` clears it.
///   - `header_size`: the minimum number of buffered bytes before a request
///     frame's length is known; the reactor calls `process_frames` only once
///     this many bytes have arrived.
///   - `on_shutdown` (optional): invoked once with `ctx` after every reactor has
///     stopped, for the application to flush durable state: by `run` after it
///     joins its reactors, or by a reactor built with `create` when its loop exits.
///     Reactors built with `createMulti` never invoke it themselves.
///   - `release_check` (optional): the reactor calls it for each parked
///     connection when its doorbell rings, to decide whether the staged
///     response may now be written. Null means the consumer never parks.
pub const Handler = struct {
    process_frames: *const fn (ctx: *anyopaque, conn: *connection.Connection) void,
    header_size: usize,
    on_shutdown: ?*const fn (ctx: *anyopaque) void = null,
    release_check: ?*const fn (ctx: *anyopaque, gate_durable_seq: u64, gate_quorum_seq: u64) ReleaseVerdict = null,
    /// Max time a connection may stay parked before the reactor fails it (closes; the client
    /// retries idempotently). Bounds a quorum-loss or wedged-flush wait the way the engine's
    /// quorum deadline bounds the synchronous path. 0 (default) means no deadline.
    parked_deadline_ms: i64 = 0,
};

pub const EpollServer = struct {
    allocator: std.mem.Allocator,
    ctx: *anyopaque,
    handler: Handler,
    config: ServerConfig,
    epoll_fd: sys.fd_t,
    listen_fd: sys.fd_t,
    doorbell_fd: sys.fd_t,
    parked_count: u32 = 0,
    stop_requested: std.atomic.Value(bool) = .init(false),
    invokes_shutdown_hook: bool,
    connections: [MAX_CONNECTIONS]connection.Connection,

    fd_to_slot: std.AutoHashMap(sys.fd_t, u16),

    free_slot_stack: []u16,
    free_slot_count: u32,

    buffer_pairs: []connection.BufferPair,
    free_stack: []u16,
    free_count: u32,
    buf_pool_size: u32,

    binary_write_fds: [MAX_CONNECTIONS]sys.fd_t = undefined,
    binary_write_count: u32 = 0,

    const Self = @This();

    /// Construct `count` reactors sharing `ctx` and `handler`; only the first
    /// registers the shutdown pipe with its epoll instance. None of them invokes
    /// `handler.on_shutdown`: the caller does, once every reactor has stopped.
    /// The connection buffers are reserved here, `BUFFER_POOL_SIZE` pairs per reactor.
    pub fn createMulti(allocator: std.mem.Allocator, ctx: *anyopaque, handler: Handler, config: ServerConfig, count: u32) ![]*Self {
        const reactors = try allocator.alloc(*Self, count);
        errdefer allocator.free(reactors);
        for (reactors, 0..) |*rp, i| {
            rp.* = try createOne(allocator, ctx, handler, config, .{ .register_shutdown = i == 0, .invokes_shutdown_hook = false });
        }
        return reactors;
    }

    /// Construct a single reactor that owns the shutdown-pipe registration and invokes
    /// `handler.on_shutdown` when its loop exits.
    pub fn create(allocator: std.mem.Allocator, ctx: *anyopaque, handler: Handler, config: ServerConfig) !*Self {
        return createOne(allocator, ctx, handler, config, .{ .register_shutdown = true, .invokes_shutdown_hook = true });
    }

    const Role = struct {
        register_shutdown: bool,
        invokes_shutdown_hook: bool,
    };

    fn createOne(allocator: std.mem.Allocator, ctx: *anyopaque, handler: Handler, config: ServerConfig, role: Role) !*Self {
        const listen_fd = try sys.socket(
            sys.AF.INET,
            @as(u32, sys.SOCK.STREAM | sys.SOCK.NONBLOCK | sys.SOCK.CLOEXEC),
            0,
        );
        errdefer sys.close(listen_fd);

        try sys.setsockopt(listen_fd, sys.SOL.SOCKET, sys.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1)));
        try sys.setsockopt(listen_fd, sys.SOL.SOCKET, sys.SO.REUSEPORT, &std.mem.toBytes(@as(c_int, 1)));

        const addr = sys.sockaddr.in{
            .port = std.mem.nativeToBig(u16, config.port),
            .addr = @bitCast(config.bind_address),
        };
        try sys.bind(listen_fd, @ptrCast(&addr), @sizeOf(sys.sockaddr.in));

        try sys.listen(listen_fd, 4096);

        const epoll_fd = try sys.epollCreate();
        errdefer sys.close(epoll_fd);

        var listen_event = sys.epoll_event{
            .events = sys.EPOLL.IN,
            .data = .{ .fd = listen_fd },
        };
        try sys.epollCtl(epoll_fd, sys.EPOLL.CTL_ADD, listen_fd, &listen_event);

        if (role.register_shutdown) {
            const shutdown_fd = signal.getShutdownPipeFd();
            if (shutdown_fd != -1) {
                var shutdown_event = sys.epoll_event{
                    .events = sys.EPOLL.IN,
                    .data = .{ .fd = shutdown_fd },
                };
                try sys.epollCtl(epoll_fd, sys.EPOLL.CTL_ADD, shutdown_fd, &shutdown_event);
            }
        }

        const doorbell_fd = try sys.eventfd(sys.EFD.NONBLOCK | sys.EFD.CLOEXEC);
        errdefer sys.close(doorbell_fd);
        var doorbell_event = sys.epoll_event{
            .events = sys.EPOLL.IN,
            .data = .{ .fd = doorbell_fd },
        };
        try sys.epollCtl(epoll_fd, sys.EPOLL.CTL_ADD, doorbell_fd, &doorbell_event);

        const buf_pool_size: u32 = BUFFER_POOL_SIZE;
        const buffer_bytes = try sys.reserve(buf_pool_size * @sizeOf(connection.BufferPair));
        errdefer sys.release(buffer_bytes);
        const buffer_pairs: []connection.BufferPair = std.mem.bytesAsSlice(connection.BufferPair, buffer_bytes);
        const buf_free_stack = try allocator.alloc(u16, buf_pool_size);
        errdefer allocator.free(buf_free_stack);

        const slot_stack = try allocator.alloc(u16, MAX_CONNECTIONS);
        errdefer allocator.free(slot_stack);

        const server = try allocator.create(Self);
        errdefer allocator.destroy(server);

        server.allocator = allocator;
        server.ctx = ctx;
        server.handler = handler;
        server.config = config;
        server.epoll_fd = epoll_fd;
        server.listen_fd = listen_fd;
        server.doorbell_fd = doorbell_fd;
        server.parked_count = 0;
        server.stop_requested = .init(false);
        server.invokes_shutdown_hook = role.invokes_shutdown_hook;
        server.buffer_pairs = buffer_pairs;
        server.free_stack = buf_free_stack;
        server.buf_pool_size = buf_pool_size;
        server.fd_to_slot = std.AutoHashMap(sys.fd_t, u16).init(allocator);
        server.free_slot_stack = slot_stack;
        server.binary_write_count = 0;

        for (&server.connections) |*c| {
            c.* = connection.Connection{};
        }

        server.free_slot_count = MAX_CONNECTIONS;
        for (0..MAX_CONNECTIONS) |i| {
            server.free_slot_stack[i] = @intCast(i);
        }

        server.free_count = buf_pool_size;
        for (0..buf_pool_size) |i| {
            server.free_stack[i] = @intCast(i);
        }

        log.info("Listening on {d}.{d}.{d}.{d}:{d} (epoll fd={d}, listen fd={d}, buffer pool={d})", .{
            config.bind_address[0], config.bind_address[1], config.bind_address[2], config.bind_address[3],
            config.port,            epoll_fd,               listen_fd,              buf_pool_size,
        });

        if (config.isProtectedMode()) {
            log.warn("PROTECTED MODE: listening on non-loopback address with no trusted IPs configured. " ++
                "Non-loopback connections will be rejected. Set ZIGSTORE_TRUSTED to allow specific IPs.", .{});
        }

        return server;
    }

    pub fn destroy(self: *Self) void {
        for (&self.connections) |*c| {
            if (c.isActive() and c.fd != -1) {
                sys.close(c.fd);
                if (c.buf) |bp| self.releaseBuffer(bp);
                c.reset();
            }
        }

        sys.close(self.epoll_fd);
        sys.close(self.listen_fd);
        sys.close(self.doorbell_fd);
        signal.closeShutdownPipe();

        self.fd_to_slot.deinit();
        const allocator = self.allocator;
        allocator.free(self.free_slot_stack);
        allocator.free(self.free_stack);
        sys.release(self.bufferBytes());
        allocator.destroy(self);
    }

    /// Run the event loop until shutdown is signalled or `stop` is called. On exit a
    /// reactor built with `create` invokes the handler's `on_shutdown` hook, if any.
    pub fn run(self: *Self) !void {
        var events: [MAX_EVENTS]sys.epoll_event = undefined;
        const shutdown_fd = signal.getShutdownPipeFd();

        log.info("Entering event loop", .{});

        while (!signal.shutdownRequested() and !self.stop_requested.load(.acquire)) {
            const timeout_ms: i32 = if (self.parked_count > 0) PARKED_POLL_MS else 1000;
            const n = try sys.epollWait(self.epoll_fd, &events, timeout_ms);

            self.binary_write_count = 0;
            if (self.dispatchEvents(events[0..n], shutdown_fd)) break;

            self.flushBinaryWrites();

            if (self.parked_count > 0) self.releaseParked();

            self.sweepIdleConnections();
        }

        log.info("Event loop exiting", .{});
        if (!self.invokes_shutdown_hook) return;
        if (self.handler.on_shutdown) |on_shutdown| {
            on_shutdown(self.ctx);
        }
    }

    fn dispatchEvents(self: *Self, events: []const sys.epoll_event, shutdown_fd: sys.fd_t) bool {
        var listen_ready = false;
        for (events) |ev| {
            const fd = ev.data.fd;
            if (fd == self.listen_fd) {
                listen_ready = true;
            } else if (fd == shutdown_fd) {
                log.info("Shutdown signal received via pipe", .{});
                return true;
            } else if (fd == self.doorbell_fd) {
                self.drainDoorbell();
            } else {
                self.handleEvent(fd, ev.events);
            }
        }
        if (listen_ready) self.acceptConnection();
        return false;
    }

    fn acceptConnection(self: *Self) void {
        for (0..MAX_ACCEPTS_PER_EVENT) |_| {
            var peer_addr: sys.sockaddr = undefined;
            var addr_len: sys.socklen_t = @sizeOf(sys.sockaddr);
            const client_fd = sys.accept4(self.listen_fd, &peer_addr, &addr_len, @as(u32, sys.SOCK.NONBLOCK | sys.SOCK.CLOEXEC)) catch |err| {
                if (err == error.WouldBlock) return;
                log.warn("Accept failed: {}", .{err});
                return;
            };

            if (peer_addr.family != sys.AF.INET) {
                log.warn("Rejected connection: unexpected address family {d}", .{peer_addr.family});
                sys.close(client_fd);
                continue;
            }
            const in_addr: *const sys.sockaddr.in = @ptrCast(@alignCast(&peer_addr));
            const octets: [4]u8 = @bitCast(in_addr.addr);
            if (!self.config.isAllowed(octets)) {
                log.warn("Protected mode: rejected connection from {d}.{d}.{d}.{d}", .{
                    octets[0], octets[1], octets[2], octets[3],
                });
                sys.close(client_fd);
                continue;
            }

            if (!self.hasCapacity()) self.evictIdleConnection();
            if (!self.hasCapacity()) {
                log.warn("No free connection slot or buffer, rejecting fd={d} (pool={d})", .{ client_fd, self.buf_pool_size });
                sys.close(client_fd);
                continue;
            }

            const free = self.findFreeSlot().?;
            self.setupConnection(client_fd, free.conn, free.idx, self.acquireBuffer().?);
        }
    }

    fn hasCapacity(self: *const Self) bool {
        return self.free_slot_count > 0 and self.free_count > 0;
    }

    fn setupConnection(self: *Self, client_fd: sys.fd_t, slot: *connection.Connection, slot_idx: u16, bp: *connection.BufferPair) void {
        sys.setsockopt(client_fd, sys.IPPROTO.TCP, sys.TCP.NODELAY, &std.mem.toBytes(@as(c_int, 1))) catch {};

        slot.fd = client_fd;
        slot.phase = .reading_request;
        slot.buf = bp;
        slot.bytes_read = 0;
        slot.last_activity = sys.timestamp();

        self.fd_to_slot.put(client_fd, slot_idx) catch {
            log.warn("fd_to_slot map full for fd={d}", .{client_fd});
            sys.close(client_fd);
            self.releaseBuffer(bp);
            slot.reset();
            self.returnSlot(slot_idx);
            return;
        };

        var ev = sys.epoll_event{
            .events = sys.EPOLL.IN | sys.EPOLL.ET | sys.EPOLL.HUP | sys.EPOLL.ERR,
            .data = .{ .fd = client_fd },
        };
        sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_ADD, client_fd, &ev) catch {
            log.warn("epoll_ctl ADD failed for fd={d}", .{client_fd});
            sys.close(client_fd);
            _ = self.fd_to_slot.remove(client_fd);
            self.releaseBuffer(bp);
            slot.reset();
            self.returnSlot(slot_idx);
        };
    }

    fn handleEvent(self: *Self, fd: sys.fd_t, events: u32) void {
        const conn = self.findConnection(fd) orelse {
            if (self.fd_to_slot.contains(fd)) self.closeConnection(fd);
            return;
        };

        if (events & (sys.EPOLL.ERR | sys.EPOLL.HUP) != 0) {
            self.closeConnection(fd);
            return;
        }

        if (events & sys.EPOLL.IN != 0 and conn.phase == .reading_request) {
            if (self.drainAndProcess(fd, conn)) return;
            if (conn.response_len > 0) {
                conn.last_activity = sys.timestamp();
                if (conn.gate_durable_seq != 0) {
                    conn.phase = .awaiting_durability;
                    conn.parked_at_ms = sys.milliTimestamp();
                    self.parked_count += 1;
                } else {
                    conn.bytes_written = 0;
                    conn.phase = .writing_response;
                    self.binary_write_fds[self.binary_write_count] = fd;
                    self.binary_write_count += 1;
                }
            }
        }

        if (events & sys.EPOLL.OUT != 0 and conn.phase == .writing_response) {
            self.finishBinaryWrite(fd, conn);
        }
    }

    fn flushBinaryWrites(self: *Self) void {
        for (self.binary_write_fds[0..self.binary_write_count]) |fd| {
            const conn = self.findConnection(fd) orelse continue;
            if (conn.phase != .writing_response) continue;
            self.finishBinaryWrite(fd, conn);
        }
        self.binary_write_count = 0;
    }

    fn drainDoorbell(self: *Self) void {
        var buf: [8]u8 = undefined;
        while (true) {
            _ = sys.read(self.doorbell_fd, &buf) catch break;
        }
    }

    /// Writes to this reactor's doorbell eventfd — the durability listener's wakeup. Safe to call
    /// from any thread (a single `write` of 8 bytes to an `EFD_NONBLOCK` eventfd is atomic and
    /// never blocks; a saturated counter simply coalesces).
    pub fn ringDoorbell(self: *Self) void {
        const one: u64 = 1;
        _ = sys.write(self.doorbell_fd, std.mem.asBytes(&one)) catch {};
    }

    /// Asks this reactor's `run` to return after its current iteration, without the process-wide
    /// shutdown signal. Safe to call from any thread; the doorbell wakes a reactor blocked in
    /// `epoll_wait`.
    pub fn stop(self: *Self) void {
        self.stop_requested.store(true, .release);
        self.ringDoorbell();
    }

    /// Scans parked connections and releases (or fails) each whose gate the handler now clears.
    /// Called only at the top of the run loop — never nested inside a write — so `finishBinaryWrite`
    /// re-drain/re-park transitions stay well-defined.
    fn releaseParked(self: *Self) void {
        const check = self.handler.release_check orelse return;
        const deadline = self.handler.parked_deadline_ms;
        const now = if (deadline > 0) sys.milliTimestamp() else 0;
        for (&self.connections) |*conn| {
            if (conn.phase != .awaiting_durability) continue;
            const fd = conn.fd;
            switch (check(self.ctx, conn.gate_durable_seq, conn.gate_quorum_seq)) {
                .wait => {
                    if (deadline > 0 and now - conn.parked_at_ms > deadline) {
                        log.warn("parked fd={d} exceeded {d}ms deadline (durable/quorum gate unmet) — failing", .{ fd, deadline });
                        self.closeConnection(fd);
                    }
                },
                .release => {
                    conn.gate_durable_seq = 0;
                    conn.gate_quorum_seq = 0;
                    conn.bytes_written = 0;
                    conn.phase = .writing_response;
                    self.parked_count -= 1;
                    self.finishBinaryWrite(fd, conn);
                },
                .fail => {
                    self.closeConnection(fd);
                },
            }
        }
    }

    fn drainAndProcess(self: *Self, fd: sys.fd_t, conn: *connection.Connection) bool {
        const bp = conn.buf orelse {
            self.closeConnection(fd);
            return true;
        };
        while (true) {
            const remaining = bp.request_buf[conn.bytes_read..];
            if (remaining.len == 0) break;
            const n = sys.read(fd, remaining) catch |err| {
                if (err == error.WouldBlock) break;
                self.closeConnection(fd);
                return true;
            };
            if (n == 0) {
                if (conn.response_len == 0 and conn.bytes_read >= self.handler.header_size) {
                    self.handler.process_frames(self.ctx, conn);
                }
                if (conn.response_len > 0) break;
                self.closeConnection(fd);
                return true;
            }
            conn.bytes_read += n;
            if (conn.response_len == 0 and conn.bytes_read >= self.handler.header_size) {
                self.handler.process_frames(self.ctx, conn);
            }
        }
        if (conn.response_len == 0 and conn.bytes_read >= self.handler.header_size) {
            self.handler.process_frames(self.ctx, conn);
        }
        if (conn.response_len == 0 and conn.bytes_read >= bp.request_buf.len) {
            log.warn("Request frame exceeds buffer for fd={d}, closing", .{fd});
            self.closeConnection(fd);
            return true;
        }
        return false;
    }

    fn finishBinaryWrite(self: *Self, fd: sys.fd_t, conn: *connection.Connection) void {
        for (0..MAX_RESPONSES_PER_WAKEUP) |_| {
            var done = false;
            while (!done) {
                done = conn.writeChunk() catch {
                    self.closeConnection(fd);
                    return;
                };
                if (!done) {
                    self.armForWrite(conn);
                    return;
                }
            }

            conn.bytes_written = 0;
            conn.response_len = 0;
            conn.phase = .reading_request;
            conn.last_activity = sys.timestamp();

            if (self.drainAndProcess(fd, conn)) return;
            if (conn.response_len > 0) {
                if (conn.gate_durable_seq != 0) {
                    if (conn.armed_for_write) {
                        self.armForRead(conn);
                        if (conn.fd == -1) return;
                        conn.armed_for_write = false;
                    }
                    conn.phase = .awaiting_durability;
                    conn.parked_at_ms = sys.milliTimestamp();
                    self.parked_count += 1;
                    return;
                }
                conn.bytes_written = 0;
                conn.phase = .writing_response;
                continue;
            }

            if (conn.armed_for_write) {
                self.armForRead(conn);
                conn.armed_for_write = false;
            }
            return;
        }
        self.armForWrite(conn);
    }

    fn closeConnection(self: *Self, fd: sys.fd_t) void {
        sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_DEL, fd, null) catch {};

        if (self.fd_to_slot.get(fd)) |slot_idx| {
            const conn = &self.connections[slot_idx];
            if (conn.phase == .awaiting_durability) self.parked_count -= 1;
            if (conn.buf) |bp| self.releaseBuffer(bp);
            conn.reset();
            self.returnSlot(slot_idx);
        }

        _ = self.fd_to_slot.remove(fd);
        sys.close(fd);
    }

    fn armForWrite(self: *Self, conn: *connection.Connection) void {
        var ev = sys.epoll_event{
            .events = sys.EPOLL.OUT | sys.EPOLL.ET | sys.EPOLL.HUP | sys.EPOLL.ERR,
            .data = .{ .fd = conn.fd },
        };
        conn.armed_for_write = true;
        sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_MOD, conn.fd, &ev) catch {
            self.closeConnection(conn.fd);
        };
    }

    fn armForRead(self: *Self, conn: *connection.Connection) void {
        var ev = sys.epoll_event{
            .events = sys.EPOLL.IN | sys.EPOLL.ET | sys.EPOLL.HUP | sys.EPOLL.ERR,
            .data = .{ .fd = conn.fd },
        };
        sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_MOD, conn.fd, &ev) catch {
            self.closeConnection(conn.fd);
        };
    }

    fn sweepIdleConnections(self: *Self) void {
        const now = sys.timestamp();
        for (&self.connections) |*c| {
            if (!c.isActive() or c.fd == -1) continue;
            if (!isIdleCandidate(c)) continue;
            if (now - c.last_activity > CONNECTION_TIMEOUT_S) {
                self.closeConnection(c.fd);
            }
        }
    }

    fn evictIdleConnection(self: *Self) void {
        var oldest_time: i64 = std.math.maxInt(i64);
        var oldest_fd: sys.fd_t = -1;

        for (&self.connections) |*c| {
            if (isIdleCandidate(c) and c.last_activity < oldest_time) {
                oldest_time = c.last_activity;
                oldest_fd = c.fd;
            }
        }

        if (oldest_fd != -1) self.closeConnection(oldest_fd);
    }

    fn isIdleCandidate(c: *const connection.Connection) bool {
        return c.phase == .reading_request or c.phase == .writing_response;
    }

    fn findConnection(self: *Self, fd: sys.fd_t) ?*connection.Connection {
        const slot_idx = self.fd_to_slot.get(fd) orelse return null;
        const conn = &self.connections[slot_idx];
        if (conn.isActive()) return conn;
        return null;
    }

    fn findFreeSlot(self: *Self) ?struct { conn: *connection.Connection, idx: u16 } {
        if (self.free_slot_count == 0) return null;
        self.free_slot_count -= 1;
        const idx = self.free_slot_stack[self.free_slot_count];
        return .{ .conn = &self.connections[idx], .idx = idx };
    }

    fn returnSlot(self: *Self, idx: u16) void {
        self.free_slot_stack[self.free_slot_count] = idx;
        self.free_slot_count += 1;
    }

    fn bufferBytes(self: *Self) []align(sys.RESERVE_ALIGNMENT) u8 {
        return @alignCast(std.mem.sliceAsBytes(self.buffer_pairs));
    }

    fn acquireBuffer(self: *Self) ?*connection.BufferPair {
        if (self.free_count == 0) return null;
        self.free_count -= 1;
        const idx = self.free_stack[self.free_count];
        return &self.buffer_pairs[idx];
    }

    fn releaseBuffer(self: *Self, pair: *connection.BufferPair) void {
        const base = @intFromPtr(self.buffer_pairs.ptr);
        const addr = @intFromPtr(pair);
        const idx: u32 = @intCast((addr - base) / @sizeOf(connection.BufferPair));
        if (idx >= self.buf_pool_size) return;

        sys.discard(std.mem.asBytes(pair));

        self.free_stack[self.free_count] = @intCast(idx);
        self.free_count += 1;
    }
};

test "EpollServer MAX_CONNECTIONS is reasonable" {
    try std.testing.expect(MAX_CONNECTIONS >= 1024);
    try std.testing.expect(MAX_CONNECTIONS <= 65536);
}

test "Buffer pool size fits in u16" {
    try std.testing.expect(BUFFER_POOL_SIZE <= std.math.maxInt(u16));
}

test "Connection timeout constants are reasonable" {
    try std.testing.expect(CONNECTION_TIMEOUT_S > 0);
    try std.testing.expect(CONNECTION_TIMEOUT_S <= 300);
}

const ParkTestHandler = struct {
    fn processFrames(_: *anyopaque, _: *connection.Connection) void {}
    fn releaseFail(_: *anyopaque, _: u64, _: u64) ReleaseVerdict {
        return .fail;
    }
    fn releaseGo(_: *anyopaque, _: u64, _: u64) ReleaseVerdict {
        return .release;
    }
    fn releaseWait(_: *anyopaque, _: u64, _: u64) ReleaseVerdict {
        return .wait;
    }
};

fn parkTestServer(handler: Handler) !*EpollServer {
    var ctx: u8 = 0;
    return EpollServer.create(std.testing.allocator, &ctx, handler, .{ .port = 0, .thread_count = 2 });
}

fn injectParkedConn(server: *EpollServer, fd: sys.fd_t) void {
    const free = server.findFreeSlot().?;
    const bp = server.acquireBuffer().?;
    free.conn.fd = fd;
    free.conn.buf = bp;
    free.conn.phase = .awaiting_durability;
    free.conn.gate_durable_seq = 1;
    free.conn.response_len = 0;
    server.fd_to_slot.put(fd, free.idx) catch unreachable;
    server.parked_count += 1;
}

fn unixSocket() !sys.fd_t {
    return sys.socket(sys.AF.UNIX, sys.SOCK.STREAM, 0);
}

test "releaseParked .fail un-parks exactly once — no parked_count double-decrement" {
    const server = try parkTestServer(.{
        .process_frames = ParkTestHandler.processFrames,
        .header_size = 8,
        .release_check = ParkTestHandler.releaseFail,
    });
    defer server.destroy();

    const fd = try unixSocket();
    injectParkedConn(server, fd);
    try std.testing.expectEqual(@as(u32, 1), server.parked_count);

    server.releaseParked();

    try std.testing.expectEqual(@as(u32, 0), server.parked_count);
    try std.testing.expect(server.findConnection(fd) == null);
}

test "releaseParked deadline-fail un-parks exactly once" {
    const server = try parkTestServer(.{
        .process_frames = ParkTestHandler.processFrames,
        .header_size = 8,
        .release_check = ParkTestHandler.releaseWait,
        .parked_deadline_ms = 1,
    });
    defer server.destroy();

    const fd = try unixSocket();
    injectParkedConn(server, fd);
    const slot = server.fd_to_slot.get(fd).?;
    server.connections[slot].parked_at_ms = sys.milliTimestamp() - 1000;

    server.releaseParked();

    try std.testing.expectEqual(@as(u32, 0), server.parked_count);
}

fn fdIsOpen(fd: sys.fd_t) bool {
    return std.os.linux.errno(std.os.linux.fcntl(fd, std.os.linux.F.GETFD, 0)) == .SUCCESS;
}

fn plainTestServer() !*EpollServer {
    return parkTestServer(.{
        .process_frames = ParkTestHandler.processFrames,
        .header_size = 8,
    });
}

test "handleEvent leaves an fd the reactor does not own untouched" {
    const server = try plainTestServer();
    defer server.destroy();

    const unowned = try unixSocket();
    defer sys.close(unowned);

    server.handleEvent(unowned, sys.EPOLL.IN);

    try std.testing.expect(fdIsOpen(unowned));
    try std.testing.expect(!server.fd_to_slot.contains(unowned));
}

test "handleEvent on a stale event for an already-closed fd does not abort the reactor" {
    const server = try plainTestServer();
    defer server.destroy();

    const recycled = try unixSocket();
    sys.close(recycled);

    server.handleEvent(recycled, sys.EPOLL.IN);
}

test "handleEvent still reaps an owned slot whose connection went inactive" {
    const server = try plainTestServer();
    defer server.destroy();

    const fd = try unixSocket();
    const free = server.findFreeSlot().?;
    free.conn.phase = .empty;
    try server.fd_to_slot.put(fd, free.idx);

    server.handleEvent(fd, sys.EPOLL.IN);

    try std.testing.expect(!server.fd_to_slot.contains(fd));
    try std.testing.expect(!fdIsOpen(fd));
}

fn listenPort(server: *EpollServer) u16 {
    var addr: sys.sockaddr.in = undefined;
    var len: sys.socklen_t = @sizeOf(sys.sockaddr.in);
    _ = std.os.linux.getsockname(server.listen_fd, @ptrCast(&addr), &len);
    return std.mem.bigToNative(u16, addr.port);
}

fn connectLoopback(port: u16) !sys.fd_t {
    const fd = try sys.socket(sys.AF.INET, sys.SOCK.STREAM | sys.SOCK.CLOEXEC, 0);
    errdefer sys.close(fd);
    const addr = sys.sockaddr.in{ .port = std.mem.nativeToBig(u16, port), .addr = @bitCast([4]u8{ 127, 0, 0, 1 }) };
    const rc = std.os.linux.connect(fd, @ptrCast(&addr), @sizeOf(sys.sockaddr.in));
    if (std.os.linux.errno(rc) != .SUCCESS) return error.ConnectFailed;
    return fd;
}

fn acceptPending(server: *EpollServer, connections: usize) void {
    for (0..connections) |_| server.acceptConnection();
}

test "a connection refused for an exhausted buffer pool gives its slot back" {
    const server = try plainTestServer();
    defer server.destroy();
    const port = listenPort(server);

    var clients: [BUFFER_POOL_SIZE + 100]sys.fd_t = undefined;
    var opened: usize = 0;
    defer for (clients[0..opened]) |fd| sys.close(fd);

    for (0..server.buf_pool_size) |_| {
        clients[opened] = try connectLoopback(port);
        opened += 1;
    }
    acceptPending(server, opened);
    try std.testing.expectEqual(@as(u32, 0), server.free_count);
    const slots_with_pool_full = server.free_slot_count;

    for (0..100) |_| {
        clients[opened] = try connectLoopback(port);
        opened += 1;
    }
    acceptPending(server, 100);

    try std.testing.expectEqual(slots_with_pool_full, server.free_slot_count);
    try std.testing.expectEqual(@as(u32, 0), server.free_count);
}

test "a connection epoll refuses gives its slot and buffer back" {
    const server = try plainTestServer();
    defer server.destroy();

    const not_pollable = try sys.open("/dev/null", .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0);
    const slots_before = server.free_slot_count;
    const buffers_before = server.free_count;

    const free = server.findFreeSlot().?;
    server.setupConnection(not_pollable, free.conn, free.idx, server.acquireBuffer().?);

    try std.testing.expectEqual(slots_before, server.free_slot_count);
    try std.testing.expectEqual(buffers_before, server.free_count);
    try std.testing.expect(!server.fd_to_slot.contains(not_pollable));
}

test "a reactor's buffer pool is resident only while a connection holds the buffer" {
    // Goal: a reactor must not pay for buffers no connection is using, and a buffer must come
    // back from the pool zeroed whatever its last connection left in it. Method: measure the
    // pool's resident bytes at start-up, with one buffer written end to end, and after its
    // release, allowing for a kernel that backs the pool with huge pages.
    const server = try plainTestServer();
    defer server.destroy();
    const pool = server.bufferBytes();
    try std.testing.expectEqual(@as(usize, 0), try sys.residentBytes(pool));

    const pair = server.acquireBuffer().?;
    @memset(std.mem.asBytes(pair), 0xAB);
    try std.testing.expect(try sys.residentBytes(pool) >= @sizeOf(connection.BufferPair));

    server.releaseBuffer(pair);
    try std.testing.expect(try sys.residentBytes(pool) <= 2 * sys.HUGE_PAGE_SIZE_MAX);
    try std.testing.expect(std.mem.allEqual(u8, std.mem.asBytes(pair), 0));
    try std.testing.expectEqual(server.buf_pool_size, server.free_count);
}

test "every buffer pair starts on an OS page, so its release can drop its pages" {
    try std.testing.expectEqual(@as(usize, 0), @sizeOf(connection.BufferPair) % (64 * 1024));
}

fn socketPair() ![2]sys.fd_t {
    var fds: [2]sys.fd_t = undefined;
    const rc = std.os.linux.socketpair(sys.AF.UNIX, sys.SOCK.STREAM | sys.SOCK.NONBLOCK | sys.SOCK.CLOEXEC, 0, &fds);
    if (std.os.linux.errno(rc) != .SUCCESS) return error.SocketPairFailed;
    return fds;
}

fn injectConnection(server: *EpollServer, fd: sys.fd_t, phase: connection.Phase) !*connection.Connection {
    const free = server.findFreeSlot().?;
    free.conn.fd = fd;
    free.conn.buf = server.acquireBuffer().?;
    free.conn.phase = phase;
    free.conn.last_activity = sys.timestamp();
    try server.fd_to_slot.put(fd, free.idx);
    var ev = sys.epoll_event{
        .events = sys.EPOLL.IN | sys.EPOLL.ET | sys.EPOLL.HUP | sys.EPOLL.ERR,
        .data = .{ .fd = fd },
    };
    try sys.epollCtl(server.epoll_fd, sys.EPOLL.CTL_ADD, fd, &ev);
    return free.conn;
}

test "a connection that stops reading its response is swept after the timeout" {
    const server = try plainTestServer();
    defer server.destroy();
    const pair = try socketPair();
    defer sys.close(pair[1]);

    const conn = try injectConnection(server, pair[0], .writing_response);
    conn.response_len = 16;
    conn.last_activity = sys.timestamp() - CONNECTION_TIMEOUT_S - 1;

    server.sweepIdleConnections();

    try std.testing.expect(!server.fd_to_slot.contains(pair[0]));
    try std.testing.expectEqual(server.buf_pool_size, server.free_count);
}

test "a client that trickles partial request bytes is still swept after the timeout" {
    const server = try plainTestServer();
    defer server.destroy();
    const pair = try socketPair();
    defer sys.close(pair[1]);

    const conn = try injectConnection(server, pair[0], .reading_request);
    conn.last_activity = sys.timestamp() - CONNECTION_TIMEOUT_S - 1;

    _ = try sys.write(pair[1], "x");
    server.handleEvent(pair[0], sys.EPOLL.IN);
    server.sweepIdleConnections();

    try std.testing.expect(!server.fd_to_slot.contains(pair[0]));
}

test "a full buffer pool evicts the longest-idle connection to admit a newcomer" {
    const server = try plainTestServer();
    defer server.destroy();
    const port = listenPort(server);

    var clients: [BUFFER_POOL_SIZE + 1]sys.fd_t = undefined;
    var opened: usize = 0;
    defer for (clients[0..opened]) |fd| sys.close(fd);

    for (0..server.buf_pool_size) |_| {
        clients[opened] = try connectLoopback(port);
        opened += 1;
    }
    acceptPending(server, opened);
    try std.testing.expectEqual(@as(u32, 0), server.free_count);

    const now = sys.timestamp();
    var longest_idle_fd: sys.fd_t = -1;
    for (&server.connections) |*c| {
        if (!c.isActive()) continue;
        c.last_activity = now - 5;
        if (longest_idle_fd == -1) {
            c.phase = .writing_response;
            c.last_activity = now - 20;
            longest_idle_fd = c.fd;
        }
    }

    clients[opened] = try connectLoopback(port);
    opened += 1;
    server.acceptConnection();

    try std.testing.expect(!server.fd_to_slot.contains(longest_idle_fd) or server.findConnection(longest_idle_fd).?.last_activity != now - 20);
    try std.testing.expectEqual(@as(u32, 0), server.free_count);
    try std.testing.expectEqual(server.buf_pool_size, server.fd_to_slot.count());
}

const EchoHandler = struct {
    const frame_len = 8;

    fn processFrames(_: *anyopaque, conn: *connection.Connection) void {
        const bp = conn.buf.?;
        if (conn.bytes_read < frame_len) return;
        @memcpy(bp.response_buf[0..frame_len], bp.request_buf[0..frame_len]);
        conn.response_len = frame_len;
        std.mem.copyForwards(u8, bp.request_buf[0 .. conn.bytes_read - frame_len], bp.request_buf[frame_len..conn.bytes_read]);
        conn.bytes_read -= frame_len;
    }
};

fn echoTestServer() !*EpollServer {
    return parkTestServer(.{
        .process_frames = EchoHandler.processFrames,
        .header_size = EchoHandler.frame_len,
    });
}

fn drainClient(fd: sys.fd_t) usize {
    var total: usize = 0;
    var buf: [4096]u8 = undefined;
    for (0..1024) |_| {
        const n = sys.read(fd, &buf) catch break;
        if (n == 0) break;
        total += n;
    }
    return total;
}

test "a pipelining client is served a bounded number of responses per wakeup, then resumed" {
    const server = try echoTestServer();
    defer server.destroy();
    const pair = try socketPair();
    defer sys.close(pair[1]);
    _ = try injectConnection(server, pair[0], .reading_request);

    const pipelined = 200;
    const requests: [pipelined * EchoHandler.frame_len]u8 = @splat('r');
    try std.testing.expectEqual(requests.len, try sys.write(pair[1], &requests));

    server.handleEvent(pair[0], sys.EPOLL.IN);
    server.flushBinaryWrites();
    const first_wakeup = drainClient(pair[1]);
    try std.testing.expect(first_wakeup > 0);
    try std.testing.expect(first_wakeup <= 32 * EchoHandler.frame_len);

    var delivered = first_wakeup;
    var events: [MAX_EVENTS]sys.epoll_event = undefined;
    for (0..pipelined) |_| {
        if (delivered == requests.len) break;
        const n = try sys.epollWait(server.epoll_fd, &events, 0);
        try std.testing.expectEqual(@as(usize, 1), n);
        try std.testing.expect(events[0].events & sys.EPOLL.OUT != 0);
        server.handleEvent(events[0].data.fd, events[0].events);
        delivered += drainClient(pair[1]);
    }
    try std.testing.expectEqual(requests.len, delivered);
}

test "one readiness event on the listen socket accepts a bounded number of connections" {
    const server = try plainTestServer();
    defer server.destroy();
    const port = listenPort(server);

    const pending = 100;
    var clients: [pending]sys.fd_t = undefined;
    var opened: usize = 0;
    defer for (clients[0..opened]) |fd| sys.close(fd);
    for (0..pending) |_| {
        clients[opened] = try connectLoopback(port);
        opened += 1;
    }

    server.acceptConnection();
    const first_event = server.buf_pool_size - server.free_count;
    try std.testing.expect(first_event > 0);
    try std.testing.expect(first_event < pending);

    for (0..pending) |_| {
        if (server.buf_pool_size - server.free_count == pending) break;
        server.acceptConnection();
    }
    try std.testing.expectEqual(@as(u32, pending), server.buf_pool_size - server.free_count);
}

test "a stale event for an fd closed earlier in the batch never reaches a connection that reused the fd" {
    const server = try plainTestServer();
    defer server.destroy();
    const port = listenPort(server);

    var peers: [BUFFER_POOL_SIZE]sys.fd_t = undefined;
    var peer_count: usize = 0;
    defer for (peers[0..peer_count]) |fd| sys.close(fd);

    const now = sys.timestamp();
    var victim_fd: sys.fd_t = -1;
    var victim_peer_index: usize = 0;
    for (0..server.buf_pool_size) |i| {
        const pair = try socketPair();
        peers[peer_count] = pair[1];
        peer_count += 1;
        const conn = try injectConnection(server, pair[0], .reading_request);
        conn.last_activity = now - 5;
        if (i == 0) {
            conn.last_activity = now - 20;
            victim_fd = pair[0];
            victim_peer_index = peer_count - 1;
        }
    }

    const first_newcomer = try connectLoopback(port);
    defer sys.close(first_newcomer);
    const second_newcomer = try connectLoopback(port);
    defer sys.close(second_newcomer);

    var fillers: [65536]sys.fd_t = undefined;
    var filler_count: usize = 0;
    defer for (fillers[0..filler_count]) |fd| sys.close(fd);
    for (0..fillers.len) |_| {
        const fd = try sys.open("/dev/null", .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0);
        if (fd > victim_fd) {
            sys.close(fd);
            break;
        }
        fillers[filler_count] = fd;
        filler_count += 1;
    }

    sys.close(peers[victim_peer_index]);
    peers[victim_peer_index] = peers[peer_count - 1];
    peer_count -= 1;

    const batch = [_]sys.epoll_event{
        .{ .events = sys.EPOLL.IN, .data = .{ .fd = server.listen_fd } },
        .{ .events = sys.EPOLL.IN | sys.EPOLL.HUP, .data = .{ .fd = victim_fd } },
    };
    try std.testing.expect(!server.dispatchEvents(&batch, -1));

    try std.testing.expectEqual(server.buf_pool_size, server.fd_to_slot.count());
}

test "the buffer pool per reactor does not grow with thread_count" {
    var ctx: u8 = 0;
    const server = try EpollServer.create(std.testing.allocator, &ctx, .{
        .process_frames = ParkTestHandler.processFrames,
        .header_size = 8,
    }, .{ .port = 0, .thread_count = 16 });
    defer server.destroy();

    try std.testing.expectEqual(@as(u32, BUFFER_POOL_SIZE), server.buf_pool_size);
}

test "a client that half-closes after sending its request still gets the response" {
    const server = try echoTestServer();
    defer server.destroy();
    const pair = try socketPair();
    defer sys.close(pair[1]);
    _ = try injectConnection(server, pair[0], .reading_request);

    const requests: [2 * EchoHandler.frame_len]u8 = @splat('h');
    try std.testing.expectEqual(requests.len, try sys.write(pair[1], &requests));
    _ = std.os.linux.shutdown(pair[1], std.os.linux.SHUT.WR);

    server.handleEvent(pair[0], sys.EPOLL.IN);
    server.flushBinaryWrites();

    try std.testing.expectEqual(requests.len, drainClient(pair[1]));
    try std.testing.expect(!server.fd_to_slot.contains(pair[0]));
}
