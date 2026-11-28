//! Streaming-standby replication: a leader-side `Hub` that streams durable WAL entries to
//! connected followers over a dedicated blocking-I/O port, and a follower-side `Receiver`
//! that appends each entry to the replica's own WAL, applies it through a consumer-supplied
//! hook, and acks durability back to the leader.
//!
//! **Experimental.** The port carries no encryption and no leader authentication, quorum
//! acks are taken on the follower's word, and the handshake cannot tell a follower whose
//! WAL diverged from the leader's below the leader's position (there are no timeline ids):
//! re-seed a former leader with `fetchBaseBackup`, never rejoin it on its own WAL. The hub
//! binds loopback by default; keep the port on a trusted network.
//!
//! The engine ships mechanism only. Leader election and fencing belong to the consumer
//! (e.g. a Kubernetes Lease): fence the old leader before calling `promote` on a replica.
//! Synchronous replication is opt-in via the store-owned `CommitGate` — pass
//! `Store.syncGate()` to both `HubConfig.commit_gate` and `Store.setCommitGate` and set
//! `sync_standbys > 0`, and `commit` blocks until the quorum of followers has acked the
//! entry durable.

const std = @import("std");
const Io = std.Io;
const sys = @import("sys.zig");
const TimedCondition = @import("timed_condition.zig").TimedCondition;
const wal = @import("wal.zig");
const wal_follow = @import("wal_follow.zig");
const wal_replay = @import("wal_replay.zig");
const snapshot = @import("snapshot.zig");
const page = @import("page.zig");

const log = std.log.scoped(.replication);

/// First four bytes of every replication handshake, on both directions.
pub const HANDSHAKE_MAGIC: u32 = 0x5A524550;

/// Alternate handshake magic requesting a base backup instead of a stream: the leader
/// replies with `accepted` (`durable_lsn` = the backup's WAL sequence) followed by
/// `u64 len + snapshot.meta bytes + u32 crc32`, then `u64 len + store.dat bytes +
/// u32 crc32`, and closes. The CRC32 trailers are end-to-end checks over each file's
/// bytes. A leader without a snapshot host (or one predating backups) replies `rejected`.
pub const BACKUP_MAGIC: u32 = 0x5A42414B;

/// Replication wire-protocol version; bumped on any breaking change to the stream framing.
pub const PROTOCOL_VERSION: u32 = 1;

/// Fixed byte length of a follower's name in the handshake (zero-padded).
pub const REPLICA_NAME_LEN = 32;

/// Byte length of the shared secret a hub and its followers present in the handshake.
pub const SHARED_SECRET_LEN = 32;

/// Handshake version a follower sends when it holds a shared secret: the 48-byte
/// `HandshakeRequest` is followed by the `SHARED_SECRET_LEN` secret bytes. A hub with a
/// secret accepts only this version; a hub without one accepts only `PROTOCOL_VERSION`.
/// The secret travels in the clear, so it keeps strangers off the port but does not stop
/// an on-path attacker; put the port behind a TLS tunnel or a private network for that.
pub const AUTHENTICATED_PROTOCOL_VERSION: u32 = 2;

/// Follower → leader handshake: `start_lsn` is the highest sequence the follower already
/// holds durably; the leader streams from `start_lsn + 1`.
pub const HandshakeRequest = extern struct {
    magic: u32,
    version: u32,
    start_lsn: u64,
    replica_name: [REPLICA_NAME_LEN]u8,
};

/// Leader → follower handshake reply carrying the leader's current durable LSN.
pub const HandshakeResponse = extern struct {
    magic: u32,
    status: u8,
    _pad: [3]u8 = @splat(0),
    durable_lsn: u64,
};

/// Handshake verdict: `lsn_too_old` means the leader's WAL no longer covers the follower's
/// position (re-bootstrap from a base backup); `diverged` means the follower is ahead of
/// the leader (fencing violation or split brain — operator intervention).
pub const HandshakeStatus = enum(u8) {
    accepted = 0,
    lsn_too_old = 1,
    diverged = 2,
    rejected = 3,
};

comptime {
    if (@sizeOf(HandshakeRequest) != 48) @compileError("HandshakeRequest size mismatch");
    if (@sizeOf(HandshakeResponse) != 16) @compileError("HandshakeResponse size mismatch");
}

const MSG_ENTRY: u8 = 'E';
const MSG_HEARTBEAT: u8 = 'H';
const MSG_ACK: u8 = 'A';

const MAX_STREAM_DATA_LEN: u32 = 16 * 1024 * 1024;

/// The longest `store.dat` a base backup may announce: the largest store the engine can address,
/// one `PAGE_SIZE` page for every page id below `page.INVALID_PAGE`, about 64 TiB. The length
/// arrives off the network and is reserved with `fallocate` before streaming, so a longer one is
/// a corrupt or hostile stream and is refused before any disk is claimed.
const MAX_BASE_BACKUP_LEN: u64 = @as(u64, page.INVALID_PAGE) * page.PAGE_SIZE;

/// The shortest `store.dat` a base backup may announce: its header page. `Store.init` writes and
/// syncs page 0 before anything else and nothing truncates the file, so every store a leader can
/// copy holds it. Nothing tighter holds for every store: a crash while a page is appended can
/// leave a partial page at the end, which a reopen ignores, and the snapshot meta's `page_count`
/// is read after the copy is taken, so a later checkpoint can raise it past the copy.
const MIN_BASE_BACKUP_LEN: u64 = page.PAGE_SIZE;

comptime {
    // `fallocate` takes the reservation as a signed offset.
    std.debug.assert(MAX_BASE_BACKUP_LEN <= std.math.maxInt(i64));
    std.debug.assert(MIN_BASE_BACKUP_LEN < MAX_BASE_BACKUP_LEN);
}

const MAX_FOLLOWER_SLOTS = 64;

const HANDSHAKE_TIMEOUT_MS: u64 = 5000;

const MAX_PENDING_HANDSHAKES = 16;

const ACCEPT_POLL_MS: u64 = 100;

const STOP_POLL_NS: u64 = 20 * std.time.ns_per_ms;

/// Quorum watermark for synchronous replication. `commit` blocks in `awaitQuorum` until the
/// hub advances the watermark past the entry's LSN, or fails with
/// `error.ReplicationStopped` once the hub closes the gate. The gate's memory is owned by
/// the caller, not the hub — a generated store provides one with a store-long lifetime via
/// `Store.syncGate()` — so commits can never touch a freed gate, even after `Hub.stop`.
/// The `io` runs the gate's mutex and timed waits.
pub const CommitGate = struct {
    io: Io,
    mutex: Io.Mutex = .init,
    cond: TimedCondition = .{},
    watermark: u64 = 0,
    closed: bool = false,

    watermark_pub: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    closed_pub: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    notifier: ?wal.DurabilityNotifier = null,

    /// Registers the async quorum listener — the doorbell rung when the watermark advances or
    /// the gate closes, so a parked money-op commit is woken without blocking in `awaitQuorum`.
    /// `notify` runs under the gate mutex and MUST NOT block.
    pub fn setNotifier(self: *CommitGate, n: wal.DurabilityNotifier) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.notifier = n;
    }

    /// Removes the quorum listener under the mutex — the safe teardown barrier (advance/close fire
    /// the notifier while holding this mutex, so no in-flight fire survives this call).
    pub fn clearNotifier(self: *CommitGate) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.notifier = null;
    }

    /// The published quorum watermark — a lock-free mirror for parked commits to poll on wakeup.
    pub fn watermarkPublished(self: *const CommitGate) u64 {
        return self.watermark_pub.load(.acquire);
    }

    /// Whether the gate is closed (replication stopped) — lock-free mirror for parked commits.
    pub fn closedPublished(self: *const CommitGate) bool {
        return self.closed_pub.load(.acquire);
    }

    /// Raises the watermark monotonically and wakes every waiter.
    pub fn advance(self: *CommitGate, lsn: u64) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (lsn > self.watermark) {
            self.watermark = lsn;
            self.watermark_pub.store(lsn, .release);
            self.cond.broadcast(self.io);
            if (self.notifier) |n| n.fire();
        }
    }

    /// Releases all current and future waiters with `error.ReplicationStopped`, until
    /// `reopen`.
    pub fn close(self: *CommitGate) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.closed = true;
        self.closed_pub.store(true, .release);
        self.cond.broadcast(self.io);
        if (self.notifier) |n| n.fire();
    }

    /// Re-arms a gate a previous hub closed; the watermark persists (LSNs are monotonic
    /// across hubs on the same store). Called by `Hub.start`.
    pub fn reopen(self: *CommitGate) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.closed = false;
        self.closed_pub.store(false, .release);
    }

    /// Blocks until the watermark reaches `lsn`; fails once the gate is closed.
    pub fn awaitQuorum(self: *CommitGate, lsn: u64) error{ReplicationStopped}!void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        while (self.watermark < lsn) {
            if (self.closed) return error.ReplicationStopped;
            self.cond.wait(self.io, &self.mutex);
        }
    }

    /// Blocks until the watermark reaches `lsn`, the gate closes, or `timeout_ns` elapses.
    /// `error.QuorumTimeout` is distinct from `error.ReplicationStopped`: on timeout the entry
    /// is already leader-durable AND applied and WILL replicate once a follower reattaches — the
    /// caller decides whether to surface it as retryable. A `timeout_ns` of 0 means no deadline
    /// (identical to `awaitQuorum`).
    pub fn awaitQuorumTimeout(self: *CommitGate, lsn: u64, timeout_ns: u64) error{ ReplicationStopped, QuorumTimeout }!void {
        if (timeout_ns == 0) return self.awaitQuorum(lsn);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const started = Io.Clock.awake.now(self.io);
        while (self.watermark < lsn) {
            if (self.closed) return error.ReplicationStopped;
            const elapsed: u64 = @intCast(@max(started.untilNow(self.io, .awake).toNanoseconds(), 0));
            if (elapsed >= timeout_ns) return error.QuorumTimeout;
            self.cond.timedWait(self.io, &self.mutex, timeout_ns - elapsed);
        }
    }

    /// The current quorum-acked LSN.
    pub fn current(self: *CommitGate) u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.watermark;
    }
};

/// The leader-side seam a `Hub` streams from: the store's WAL writer, data directory, and
/// (when base backups are served) its snapshot host. Obtain one from a generated store via
/// `Store.primaryHost()`. With `snapshot_host = null` the hub rejects backup requests.
pub const PrimaryHost = struct {
    wal: *wal.WalWriter,
    data_dir: []const u8,
    snapshot_host: ?snapshot.SnapshotHost = null,
};

/// The follower-side seam a `Receiver` applies through: the replica's WAL writer, the
/// store's apply ordering state, the read-only and streaming flags, the store's page-cache
/// pressure valve (`relieve_pressure`, called before each append with no lock held, so a
/// streamed burst cannot exhaust the no-steal cache), and the consumer's apply hook (the same
/// shape `recover` takes). Obtain one via `Store.replicaHost(ctx, apply_entry)`. `streaming`
/// is held true for the receiver's lifetime so the store's `promote` can refuse while streamed
/// appends are still possible.
pub const ReplicaHost = struct {
    io: Io,
    wal: *wal.WalWriter,
    apply_mutex: *Io.Mutex,
    apply_cond: *Io.Condition,
    last_applied_seq: *u64,
    read_only: *std.atomic.Value(bool),
    streaming: *std.atomic.Value(bool),
    store_ctx: *anyopaque,
    relieve_pressure: *const fn (store_ctx: *anyopaque) anyerror!void,
    ctx: *anyopaque,
    apply_entry: *const fn (ctx: *anyopaque, entry: wal_replay.ReplayEntry) anyerror!void,
};

/// Leader listener configuration. The hub binds loopback by default; binding any other
/// address requires `shared_secret`, which every follower must present in its handshake.
/// `port = 0` binds an ephemeral port (read it back via `Hub.port()`). `sync_standbys = 0` keeps replication asynchronous; `n > 0` advances
/// `commit_gate` to the n-th highest follower durable ack. The gate pointer must outlive
/// the hub — pass `Store.syncGate()` (store-owned) and wire the same pointer into
/// `Store.setCommitGate` to make commits wait on it.
pub const HubConfig = struct {
    bind_address: [4]u8 = .{ 127, 0, 0, 1 },
    port: u16 = 0,
    sync_standbys: u8 = 0,
    commit_gate: ?*CommitGate = null,
    max_followers: u8 = 8,
    heartbeat_interval_ms: u64 = 1000,
    ack_timeout_ms: u64 = 10_000,
    shared_secret: ?[SHARED_SECRET_LEN]u8 = null,
};

/// One connected follower's acks, as reported by `Hub.status`.
pub const FollowerStatus = struct {
    name: [REPLICA_NAME_LEN]u8,
    durable_ack: u64,
    applied_ack: u64,
};

/// Aggregate leader-side replication state returned by `Hub.status`.
pub const HubStatus = struct {
    durable_lsn: u64,
    quorum_lsn: u64,
    follower_count: usize,
};

/// The leader's replication listener: accepts follower handshakes on its own blocking port
/// (the epoll data plane is untouched), streams durable WAL entries with one sender thread
/// per follower, tracks acks, holds the WAL retain floor at the slowest connected
/// follower's durable ack, and drives the optional `CommitGate`.
pub const Hub = struct {
    io: Io,
    allocator: std.mem.Allocator,
    host: PrimaryHost,
    cfg: HubConfig,
    gate: ?*CommitGate,
    listener_fd: sys.fd_t,
    bound_port: u16,
    shutdown: std.atomic.Value(bool),
    accept_thread: std.Thread,
    followers_mutex: Io.Mutex,
    followers: [MAX_FOLLOWER_SLOTS]?*Follower,
    backup_mutex: Io.Mutex,
    connection_group: Io.Group,
    pending_handshakes: std.atomic.Value(u32),

    /// Binds the listener on `io`, spawns the accept thread, and returns the heap-allocated
    /// hub. Release with `stop`. Fails with `error.UnauthenticatedBind` for a non-loopback
    /// `bind_address` without a `shared_secret`.
    pub fn start(io: Io, allocator: std.mem.Allocator, host: PrimaryHost, cfg: HubConfig) !*Hub {
        std.debug.assert(cfg.max_followers <= MAX_FOLLOWER_SLOTS);
        if (cfg.bind_address[0] != 127 and cfg.shared_secret == null) return error.UnauthenticatedBind;

        const address: Io.net.IpAddress = .{ .ip4 = .{ .bytes = cfg.bind_address, .port = cfg.port } };
        var server = try address.listen(io, .{ .reuse_address = true });
        errdefer server.deinit(io);

        setSockTimeout(server.socket.handle, sys.SO.RCVTIMEO, ACCEPT_POLL_MS);

        const self = try allocator.create(Hub);
        errdefer allocator.destroy(self);

        if (cfg.commit_gate) |gate| gate.reopen();

        self.* = Hub{
            .io = io,
            .allocator = allocator,
            .host = host,
            .cfg = cfg,
            .gate = cfg.commit_gate,
            .listener_fd = server.socket.handle,
            .bound_port = server.socket.address.getPort(),
            .shutdown = std.atomic.Value(bool).init(false),
            .accept_thread = undefined,
            .followers_mutex = .init,
            .followers = @splat(null),
            .backup_mutex = .init,
            .connection_group = .init,
            .pending_handshakes = .init(0),
        };

        self.accept_thread = try std.Thread.spawn(.{}, acceptLoop, .{self});
        return self;
    }

    /// Stops accepting, closes the gate (releasing blocked synchronous commits with
    /// `error.ReplicationStopped`), disconnects and joins every follower, restores the WAL
    /// retain floor, and frees the hub. The pointer is invalid afterward.
    pub fn stop(self: *Hub) void {
        self.shutdown.store(true, .release);
        if (self.gate) |gate| gate.close();

        sys.shutdown(self.listener_fd);
        self.accept_thread.join();
        sys.close(self.listener_fd);

        self.connection_group.await(self.io) catch {};

        var live: [MAX_FOLLOWER_SLOTS]?*Follower = @splat(null);
        {
            self.followers_mutex.lockUncancelable(self.io);
            defer self.followers_mutex.unlock(self.io);
            for (&self.followers, 0..) |*slot, i| {
                if (slot.*) |f| {
                    f.closing.store(true, .release);
                    if (!f.done.load(.acquire)) sys.shutdown(f.fd);
                    live[i] = f;
                    slot.* = null;
                }
            }
        }
        for (live) |maybe| {
            if (maybe) |f| {
                f.sender_thread.join();
                self.allocator.destroy(f);
            }
        }

        self.host.wal.setRetainFloor(std.math.maxInt(u64));

        const allocator = self.allocator;
        allocator.destroy(self);
    }

    /// The bound listener port (useful with an ephemeral `port = 0`).
    pub fn port(self: *Hub) u16 {
        return self.bound_port;
    }

    /// Snapshot of leader durability, the quorum watermark, and per-follower acks (up to
    /// `out.len` entries).
    pub fn status(self: *Hub, out: []FollowerStatus) HubStatus {
        self.followers_mutex.lockUncancelable(self.io);
        defer self.followers_mutex.unlock(self.io);

        var count: usize = 0;
        for (self.followers[0..self.cfg.max_followers]) |maybe| {
            const f = maybe orelse continue;
            if (f.done.load(.acquire)) continue;
            if (count < out.len) {
                out[count] = .{
                    .name = f.name,
                    .durable_ack = f.durable_ack.load(.acquire),
                    .applied_ack = f.applied_ack.load(.acquire),
                };
            }
            count += 1;
        }

        return .{
            .durable_lsn = self.host.wal.durableBoundary().sequence,
            .quorum_lsn = if (self.gate) |gate| gate.current() else 0,
            .follower_count = count,
        };
    }

    fn acceptLoop(self: *Hub) void {
        while (!self.shutdown.load(.acquire)) {
            const fd = sys.accept4(self.listener_fd, null, null, sys.SOCK.CLOEXEC) catch |err| switch (err) {
                error.WouldBlock => continue,
                else => {
                    if (self.shutdown.load(.acquire)) return;
                    continue;
                },
            };
            if (self.pending_handshakes.fetchAdd(1, .acq_rel) >= MAX_PENDING_HANDSHAKES) {
                _ = self.pending_handshakes.fetchSub(1, .acq_rel);
                sys.close(fd);
                continue;
            }
            self.connection_group.concurrent(self.io, handleConnection, .{ self, fd }) catch |err| {
                log.warn("replication: handshake thread spawn failed: {}", .{err});
                _ = self.pending_handshakes.fetchSub(1, .acq_rel);
                sys.close(fd);
            };
        }
    }

    fn handleConnection(self: *Hub, fd: sys.fd_t) void {
        setNoDelay(fd);
        setSockTimeout(fd, sys.SO.RCVTIMEO, HANDSHAKE_TIMEOUT_MS);
        setSockTimeout(fd, sys.SO.SNDTIMEO, self.cfg.ack_timeout_ms);

        const req = self.readHandshake(fd) orelse {
            sys.close(fd);
            return;
        };

        if (req.magic == BACKUP_MAGIC) {
            self.serveBackup(fd);
            return;
        }

        const boundary = self.host.wal.durableBoundary();
        const verdict = self.judgeHandshake(req, boundary);

        if (verdict != .accepted) {
            respond(fd, verdict, boundary.sequence);
            sys.close(fd);
            return;
        }

        const follower = self.register(fd, req) catch |err| {
            log.warn("replication: rejecting follower: {}", .{err});
            respond(fd, .rejected, boundary.sequence);
            sys.close(fd);
            return;
        };

        respond(fd, .accepted, boundary.sequence);
        setSockTimeout(fd, sys.SO.RCVTIMEO, self.cfg.ack_timeout_ms);

        follower.ack_thread = std.Thread.spawn(.{}, Follower.ackLoop, .{follower}) catch |err| {
            log.err("replication: ack thread spawn failed: {}", .{err});
            self.unregister(follower);
            return;
        };
        follower.sender_thread = std.Thread.spawn(.{}, Follower.sendLoop, .{follower}) catch |err| {
            log.err("replication: sender thread spawn failed: {}", .{err});
            follower.closing.store(true, .release);
            sys.shutdown(follower.fd);
            follower.ack_thread.join();
            self.unregister(follower);
            return;
        };
    }

    fn readHandshake(self: *Hub, fd: sys.fd_t) ?HandshakeRequest {
        defer _ = self.pending_handshakes.fetchSub(1, .acq_rel);
        const deadline_ms = sys.milliTimestamp() + @as(i64, HANDSHAKE_TIMEOUT_MS);

        var req_buf: [@sizeOf(HandshakeRequest)]u8 = undefined;
        self.readFullBefore(fd, &req_buf, deadline_ms) catch return null;
        const req = std.mem.bytesToValue(HandshakeRequest, &req_buf);

        if (!self.authenticate(fd, req, deadline_ms)) {
            respond(fd, .rejected, 0);
            return null;
        }
        return req;
    }

    fn authenticate(self: *Hub, fd: sys.fd_t, req: HandshakeRequest, deadline_ms: i64) bool {
        const expected = self.cfg.shared_secret orelse return req.version == PROTOCOL_VERSION;
        if (req.version != AUTHENTICATED_PROTOCOL_VERSION) return false;
        var presented: [SHARED_SECRET_LEN]u8 = undefined;
        self.readFullBefore(fd, &presented, deadline_ms) catch return false;
        return std.crypto.timing_safe.eql([SHARED_SECRET_LEN]u8, presented, expected);
    }

    fn readFullBefore(self: *Hub, fd: sys.fd_t, buf: []u8, deadline_ms: i64) !void {
        var off: usize = 0;
        while (off < buf.len) {
            if (self.shutdown.load(.acquire)) return error.HubStopping;
            const remaining_ms = deadline_ms - sys.milliTimestamp();
            if (remaining_ms <= 0) return error.HandshakeTimeout;
            var fds = [_]sys.pollfd{.{ .fd = fd, .events = sys.POLL.IN, .revents = 0 }};
            if (try sys.poll(&fds, @intCast(@min(remaining_ms, ACCEPT_POLL_MS))) == 0) continue;
            const n = try sys.read(fd, buf[off..]);
            if (n == 0) return error.ConnectionClosed;
            off += n;
        }
    }

    fn serveBackup(self: *Hub, fd: sys.fd_t) void {
        defer sys.close(fd);

        const shost = self.host.snapshot_host orelse {
            respond(fd, .rejected, 0);
            return;
        };

        if (!self.backup_mutex.tryLock()) {
            respond(fd, .rejected, 0);
            return;
        }
        defer self.backup_mutex.unlock(self.io);

        const result = snapshot.forceBaseBackup(shost) catch |err| {
            log.warn("replication: base backup failed: {}", .{err});
            respond(fd, .rejected, 0);
            return;
        };

        respond(fd, .accepted, result.wal_sequence);

        self.streamBackupFiles(fd) catch |err| {
            log.warn("replication: base backup transfer failed: {}", .{err});
        };
        self.deleteBaseCopy();
    }

    fn streamBackupFiles(self: *Hub, fd: sys.fd_t) !void {
        const meta_path = try Io.Dir.path.join(self.allocator, &.{ self.host.data_dir, "snapshot.meta" });
        defer self.allocator.free(meta_path);
        try sendFile(self.io, fd, meta_path);

        const base_path = try Io.Dir.path.join(self.allocator, &.{ self.host.data_dir, snapshot.BASE_BACKUP_FILE });
        defer self.allocator.free(base_path);
        try sendFile(self.io, fd, base_path);
    }

    fn deleteBaseCopy(self: *Hub) void {
        const base_path = Io.Dir.path.join(self.allocator, &.{ self.host.data_dir, snapshot.BASE_BACKUP_FILE }) catch return;
        defer self.allocator.free(base_path);
        Io.Dir.cwd().deleteFile(self.io, base_path) catch {};
    }

    fn judgeHandshake(self: *Hub, req: HandshakeRequest, boundary: wal.DurableBoundary) HandshakeStatus {
        if (req.magic != HANDSHAKE_MAGIC) return .rejected;
        if (req.start_lsn > boundary.sequence) return .diverged;
        if (req.start_lsn < boundary.sequence) {
            var probe = wal_follow.FollowReader.init(self.io, self.allocator, self.host.data_dir, req.start_lsn) catch return .rejected;
            defer probe.deinit();
            const first = probe.firstSequence(boundary) catch return .rejected;
            if (first == null or first.? > req.start_lsn + 1) return .lsn_too_old;
        }
        return .accepted;
    }

    fn respond(fd: sys.fd_t, verdict: HandshakeStatus, durable_lsn: u64) void {
        const resp = HandshakeResponse{
            .magic = HANDSHAKE_MAGIC,
            .status = @intFromEnum(verdict),
            .durable_lsn = durable_lsn,
        };
        writeFull(fd, std.mem.asBytes(&resp)) catch {};
    }

    fn register(self: *Hub, fd: sys.fd_t, req: HandshakeRequest) !*Follower {
        self.followers_mutex.lockUncancelable(self.io);
        defer self.followers_mutex.unlock(self.io);

        self.reapLocked();

        const slot = blk: {
            for (self.followers[0..self.cfg.max_followers], 0..) |maybe, i| {
                if (maybe == null) break :blk i;
            }
            return error.FollowersFull;
        };

        var reader = try wal_follow.FollowReader.init(self.io, self.allocator, self.host.data_dir, req.start_lsn);
        errdefer reader.deinit();

        const follower = try self.allocator.create(Follower);
        follower.* = Follower{
            .hub = self,
            .fd = fd,
            .name = req.replica_name,
            .start_lsn = req.start_lsn,
            .durable_ack = std.atomic.Value(u64).init(req.start_lsn),
            .applied_ack = std.atomic.Value(u64).init(req.start_lsn),
            .closing = std.atomic.Value(bool).init(false),
            .done = std.atomic.Value(bool).init(false),
            .reader = reader,
            .sender_thread = undefined,
            .ack_thread = undefined,
            .slot = slot,
        };
        self.followers[slot] = follower;
        self.recomputeLocked();
        return follower;
    }

    fn unregister(self: *Hub, follower: *Follower) void {
        sys.close(follower.fd);
        follower.reader.deinit();

        self.followers_mutex.lockUncancelable(self.io);
        defer self.followers_mutex.unlock(self.io);
        self.followers[follower.slot] = null;
        self.allocator.destroy(follower);
        self.recomputeLocked();
    }

    fn reapLocked(self: *Hub) void {
        for (&self.followers) |*slot| {
            const f = slot.* orelse continue;
            if (!f.done.load(.acquire)) continue;
            f.sender_thread.join();
            self.allocator.destroy(f);
            slot.* = null;
        }
    }

    fn recompute(self: *Hub) void {
        self.followers_mutex.lockUncancelable(self.io);
        defer self.followers_mutex.unlock(self.io);
        self.recomputeLocked();
    }

    fn recomputeLocked(self: *Hub) void {
        var floor: u64 = std.math.maxInt(u64);
        var acks: [MAX_FOLLOWER_SLOTS]u64 = undefined;
        var n: usize = 0;

        for (self.followers[0..self.cfg.max_followers]) |maybe| {
            const f = maybe orelse continue;
            if (f.done.load(.acquire)) continue;
            const ack = f.durable_ack.load(.acquire);
            floor = @min(floor, ack);
            acks[n] = ack;
            n += 1;
        }

        self.host.wal.setRetainFloor(floor);

        if (self.gate) |gate| {
            if (self.cfg.sync_standbys > 0 and n >= self.cfg.sync_standbys) {
                std.mem.sort(u64, acks[0..n], {}, std.sort.desc(u64));
                gate.advance(acks[self.cfg.sync_standbys - 1]);
            }
        }
    }
};

const Follower = struct {
    hub: *Hub,
    fd: sys.fd_t,
    name: [REPLICA_NAME_LEN]u8,
    start_lsn: u64,
    durable_ack: std.atomic.Value(u64),
    applied_ack: std.atomic.Value(u64),
    closing: std.atomic.Value(bool),
    done: std.atomic.Value(bool),
    reader: wal_follow.FollowReader,
    sender_thread: std.Thread,
    ack_thread: std.Thread,
    slot: usize,

    fn sendLoop(self: *Follower) void {
        defer self.finish();

        const heartbeat_ns = self.hub.cfg.heartbeat_interval_ms * std.time.ns_per_ms;

        while (!self.closing.load(.acquire) and !self.hub.shutdown.load(.acquire)) {
            const boundary = self.hub.host.wal.durableBoundary();

            var sent = false;
            while (true) {
                const entry = (self.reader.next(boundary) catch |err| {
                    log.warn("replication: follower stream ended: {}", .{err});
                    return;
                }) orelse break;
                self.sendEntry(entry) catch return;
                sent = true;
            }
            if (sent) continue;

            if (!self.hub.host.wal.waitDurableBeyond(boundary.sequence, heartbeat_ns)) {
                self.sendHeartbeat(boundary.sequence) catch return;
            }
        }
    }

    fn sendEntry(self: *Follower, entry: wal_follow.FollowedEntry) !void {
        const header = wal.WalEntryHeader{
            .sequence = entry.sequence,
            .op_code = entry.op_code,
            .data_len = @intCast(entry.data.len),
            .checksum = entry.checksum,
        };
        var frame: [1 + wal.HEADER_SIZE]u8 = undefined;
        frame[0] = MSG_ENTRY;
        @memcpy(frame[1..], std.mem.asBytes(&header));
        try writeFull(self.fd, &frame);
        try writeFull(self.fd, entry.data);
    }

    fn sendHeartbeat(self: *Follower, durable_lsn: u64) !void {
        var frame: [9]u8 = undefined;
        frame[0] = MSG_HEARTBEAT;
        std.mem.writeInt(u64, frame[1..9], durable_lsn, .little);
        try writeFull(self.fd, &frame);
    }

    fn ackLoop(self: *Follower) void {
        while (!self.closing.load(.acquire)) {
            var frame: [17]u8 = undefined;
            readFull(self.fd, &frame) catch break;
            if (frame[0] != MSG_ACK) break;

            const durable = std.mem.readInt(u64, frame[1..9], .little);
            const applied = std.mem.readInt(u64, frame[9..17], .little);
            const previous = self.durable_ack.load(.acquire);
            const leader_durable = self.hub.host.wal.durableBoundary().sequence;
            if (durable < previous or durable > leader_durable or applied > leader_durable) {
                log.warn("replication: dropping follower that acked {d}/{d} outside [{d}, {d}]", .{ durable, applied, previous, leader_durable });
                break;
            }
            self.durable_ack.store(durable, .release);
            self.applied_ack.store(applied, .release);
            if (durable != previous) self.hub.recompute();
        }

        self.closing.store(true, .release);
        sys.shutdown(self.fd);
    }

    fn finish(self: *Follower) void {
        self.closing.store(true, .release);
        sys.shutdown(self.fd);
        self.ack_thread.join();

        {
            self.hub.followers_mutex.lockUncancelable(self.hub.io);
            defer self.hub.followers_mutex.unlock(self.hub.io);
            self.done.store(true, .release);
            sys.close(self.fd);
            self.hub.recomputeLocked();
        }

        self.reader.deinit();
    }
};

/// Follower connection configuration. `replica_name` is copied (≤ `REPLICA_NAME_LEN`
/// bytes); reconnect backoff doubles from `reconnect_min_ms` up to `reconnect_max_ms`.
/// `shared_secret` must match the hub's `HubConfig.shared_secret` (both null, or equal).
pub const ReceiverConfig = struct {
    leader_address: [4]u8,
    leader_port: u16,
    replica_name: []const u8,
    reconnect_min_ms: u64 = 200,
    reconnect_max_ms: u64 = 5000,
    ack_timeout_ms: u64 = 10_000,
    shared_secret: ?[SHARED_SECRET_LEN]u8 = null,
};

/// Receiver lifecycle phase. `needs_rebootstrap`, `diverged`, and `failed` are terminal:
/// the supervisor thread ends and an operator (or the consumer's control loop) must
/// intervene — re-seed from a base backup, resolve the split brain, or restart.
pub const ReplicaPhase = enum(u8) {
    connecting,
    streaming,
    stopped,
    needs_rebootstrap,
    diverged,
    failed,
};

/// Point-in-time receiver state from `Receiver.status`.
pub const ReceiverStatus = struct {
    phase: ReplicaPhase,
    last_applied_lsn: u64,
    last_durable_lsn: u64,
    leader_durable_lsn: u64,
};

/// The follower's streaming client: connects to the leader's `Hub`, appends each received
/// entry to the replica's own WAL, applies it under the store's apply lock, and acks
/// durability. Transient failures reconnect with backoff; fatal verdicts park the receiver
/// in a terminal phase. `start` marks the store read-only; `promote` it only after the old
/// leader is fenced.
pub const Receiver = struct {
    io: Io,
    allocator: std.mem.Allocator,
    host: ReplicaHost,
    cfg: ReceiverConfig,
    name: [REPLICA_NAME_LEN]u8,
    phase: std.atomic.Value(ReplicaPhase),
    stop_flag: std.atomic.Value(bool),
    fd_mutex: Io.Mutex,
    current_fd: ?sys.fd_t,
    last_applied: std.atomic.Value(u64),
    last_durable: std.atomic.Value(u64),
    leader_durable: std.atomic.Value(u64),
    thread: std.Thread,

    /// Marks the replica read-only, spawns the supervisor thread (connecting on `io`), and
    /// returns the heap-allocated receiver. Release with `stop`.
    pub fn start(io: Io, allocator: std.mem.Allocator, host: ReplicaHost, cfg: ReceiverConfig) !*Receiver {
        const name = try buildReplicaName(cfg.replica_name);

        host.read_only.store(true, .release);
        host.streaming.store(true, .release);
        errdefer host.streaming.store(false, .release);

        const start_seq = host.wal.getSequence();

        const self = try allocator.create(Receiver);
        errdefer allocator.destroy(self);

        self.* = Receiver{
            .io = io,
            .allocator = allocator,
            .host = host,
            .cfg = cfg,
            .name = name,
            .phase = std.atomic.Value(ReplicaPhase).init(.connecting),
            .stop_flag = std.atomic.Value(bool).init(false),
            .fd_mutex = .init,
            .current_fd = null,
            .last_applied = std.atomic.Value(u64).init(start_seq),
            .last_durable = std.atomic.Value(u64).init(start_seq),
            .leader_durable = std.atomic.Value(u64).init(0),
            .thread = undefined,
        };

        self.thread = try std.Thread.spawn(.{}, supervise, .{self});
        return self;
    }

    /// Disconnects, joins the supervisor, and frees the receiver. Does not clear the
    /// store's read-only flag — that is `promote`'s job, after fencing. The pointer is
    /// invalid afterward.
    pub fn stop(self: *Receiver) void {
        self.stop_flag.store(true, .release);
        {
            self.fd_mutex.lockUncancelable(self.io);
            defer self.fd_mutex.unlock(self.io);
            if (self.current_fd) |fd| sys.shutdown(fd);
        }
        self.thread.join();

        const allocator = self.allocator;
        allocator.destroy(self);
    }

    /// The receiver's phase and LSN positions.
    pub fn status(self: *Receiver) ReceiverStatus {
        return .{
            .phase = self.phase.load(.acquire),
            .last_applied_lsn = self.last_applied.load(.acquire),
            .last_durable_lsn = self.last_durable.load(.acquire),
            .leader_durable_lsn = self.leader_durable.load(.acquire),
        };
    }

    fn supervise(self: *Receiver) void {
        defer self.host.streaming.store(false, .release);

        const address: Io.net.IpAddress = .{ .ip4 = .{ .bytes = self.cfg.leader_address, .port = self.cfg.leader_port } };
        var backoff = self.cfg.reconnect_min_ms;

        while (!self.stop_flag.load(.acquire)) {
            self.phase.store(.connecting, .release);

            const stream = address.connect(self.io, .{ .mode = .stream }) catch {
                self.backoffSleep(&backoff);
                continue;
            };
            const fd = stream.socket.handle;
            setNoDelay(fd);
            self.setFd(fd);

            const result = self.session(fd);

            self.setFd(null);
            sys.close(fd);

            if (result) |_| {
                break;
            } else |err| switch (err) {
                error.LsnTooOld => {
                    self.phase.store(.needs_rebootstrap, .release);
                    return;
                },
                error.Diverged => {
                    self.phase.store(.diverged, .release);
                    return;
                },
                error.ApplyFailed, error.LocalWalFailed => {
                    self.phase.store(.failed, .release);
                    return;
                },
                else => {
                    if (self.phase.load(.acquire) == .streaming) backoff = self.cfg.reconnect_min_ms;
                    log.warn("replication: receiver session ended: {} — reconnecting", .{err});
                    self.backoffSleep(&backoff);
                },
            }
        }

        self.phase.store(.stopped, .release);
    }

    fn session(self: *Receiver, fd: sys.fd_t) !void {
        setSockTimeouts(fd, self.cfg.ack_timeout_ms);

        try writeHandshake(fd, .{
            .magic = HANDSHAKE_MAGIC,
            .start_lsn = self.host.wal.getSequence(),
            .replica_name = self.name,
            .shared_secret = self.cfg.shared_secret,
        });

        var resp_buf: [@sizeOf(HandshakeResponse)]u8 = undefined;
        try readFull(fd, &resp_buf);
        const resp = std.mem.bytesToValue(HandshakeResponse, &resp_buf);
        if (resp.magic != HANDSHAKE_MAGIC) return error.BadHandshake;

        switch (resp.status) {
            @intFromEnum(HandshakeStatus.accepted) => {},
            @intFromEnum(HandshakeStatus.lsn_too_old) => return error.LsnTooOld,
            @intFromEnum(HandshakeStatus.diverged) => return error.Diverged,
            else => return error.Rejected,
        }

        self.leader_durable.store(resp.durable_lsn, .release);
        self.phase.store(.streaming, .release);

        var data_buf: std.ArrayList(u8) = .empty;
        defer data_buf.deinit(self.allocator);

        var pending: u64 = 0;
        while (!self.stop_flag.load(.acquire)) {
            if (pending != 0) {
                const more_buffered = try inputPending(fd);
                if (!more_buffered) {
                    try self.settleAndAck(fd, pending);
                    pending = 0;
                }
            }

            var tag: [1]u8 = undefined;
            try readFull(fd, &tag);

            switch (tag[0]) {
                MSG_ENTRY => pending = try self.receiveEntry(fd, &data_buf),
                MSG_HEARTBEAT => {
                    var lsn_buf: [8]u8 = undefined;
                    try readFull(fd, &lsn_buf);
                    self.leader_durable.store(std.mem.readInt(u64, &lsn_buf, .little), .release);
                    try self.settleAndAck(fd, self.host.wal.getSequence());
                    pending = 0;
                },
                else => return error.BadFrame,
            }
        }
    }

    fn receiveEntry(self: *Receiver, fd: sys.fd_t, data_buf: *std.ArrayList(u8)) !u64 {
        var header_buf: [wal.HEADER_SIZE]u8 = undefined;
        try readFull(fd, &header_buf);
        const header = std.mem.bytesToValue(wal.WalEntryHeader, &header_buf);

        if (header.data_len > MAX_STREAM_DATA_LEN) return error.BadFrame;
        try data_buf.resize(self.allocator, header.data_len);
        try readFull(fd, data_buf.items);

        if (std.hash.crc.Crc32.hash(data_buf.items) != header.checksum) return error.ChecksumMismatch;

        const expected = self.host.wal.getSequence() + 1;
        if (header.sequence != expected) return error.SequenceGap;

        self.host.relieve_pressure(self.host.store_ctx) catch return error.ApplyFailed;
        const seq = self.host.wal.append(header.op_code, data_buf.items) catch return error.LocalWalFailed;
        if (seq != header.sequence) return error.LocalWalFailed;

        {
            self.host.apply_mutex.lockUncancelable(self.host.io);
            defer self.host.apply_mutex.unlock(self.host.io);
            defer self.host.apply_cond.broadcast(self.host.io);
            defer self.host.last_applied_seq.* = seq;
            self.host.apply_entry(self.host.ctx, .{
                .sequence = seq,
                .op_code = header.op_code,
                .data = data_buf.items,
            }) catch |err| {
                log.err("replication: apply of entry {d} failed: {}", .{ seq, err });
                return error.ApplyFailed;
            };
        }
        self.last_applied.store(seq, .release);

        return seq;
    }

    fn settleAndAck(self: *Receiver, fd: sys.fd_t, lsn: u64) !void {
        if (lsn > 0) {
            self.host.wal.awaitDurable(lsn) catch return error.LocalWalFailed;
            self.last_durable.store(lsn, .release);
        }

        var frame: [17]u8 = undefined;
        frame[0] = MSG_ACK;
        std.mem.writeInt(u64, frame[1..9], lsn, .little);
        std.mem.writeInt(u64, frame[9..17], self.last_applied.load(.acquire), .little);
        try writeFull(fd, &frame);
    }

    fn setFd(self: *Receiver, fd: ?sys.fd_t) void {
        self.fd_mutex.lockUncancelable(self.io);
        defer self.fd_mutex.unlock(self.io);
        self.current_fd = fd;
    }

    fn backoffSleep(self: *Receiver, backoff: *u64) void {
        var remaining_ns = backoff.* * std.time.ns_per_ms;
        while (remaining_ns > 0 and !self.stop_flag.load(.acquire)) {
            const chunk = @min(remaining_ns, STOP_POLL_NS);
            self.io.sleep(.fromNanoseconds(@intCast(chunk)), .awake) catch {};
            remaining_ns -= chunk;
        }
        backoff.* = @min(backoff.* * 2, self.cfg.reconnect_max_ms);
    }
};

/// Result of `fetchBaseBackup`: the WAL sequence the fetched base is consistent up to.
pub const BaseBackupInfo = struct {
    wal_sequence: u64,
};

/// Bootstrap (or re-bootstrap, after `needs_rebootstrap`) a replica's data directory from
/// the leader's base backup: connects to the leader's replication port, requests a
/// page-consistent copy, and downloads it beside the existing files as `store.dat.part`
/// and `snapshot.meta.part`. Only once both are complete, checksummed and synced does it
/// remove any stale `wal.bin`, rename `store.dat` and then `snapshot.meta` into place and
/// sync `data_dir`; a failed transfer leaves the replica's existing files untouched. The
/// replica needs free space for its old store and the new one together; the announced length
/// is reserved before streaming and a short disk returns `error.NoSpaceLeft`. A length beyond
/// the largest store the engine can address (about 64 TiB), or shorter than its header page,
/// returns `error.BadFrame`. Returns
/// the backup's WAL sequence. Call it with no
/// store open on `data_dir`; opening the store afterwards resumes the WAL sequence from the
/// snapshot metadata, so a `Receiver.start` continues streaming exactly past the base.
pub fn fetchBaseBackup(io: Io, allocator: std.mem.Allocator, cfg: ReceiverConfig, data_dir: []const u8) !BaseBackupInfo {
    _ = allocator;
    const name = try buildReplicaName(cfg.replica_name);

    const address: Io.net.IpAddress = .{ .ip4 = .{ .bytes = cfg.leader_address, .port = cfg.leader_port } };
    const stream = try address.connect(io, .{ .mode = .stream });
    defer stream.close(io);
    const fd = stream.socket.handle;
    setSockTimeouts(fd, cfg.ack_timeout_ms);

    try writeHandshake(fd, .{
        .magic = BACKUP_MAGIC,
        .start_lsn = 0,
        .replica_name = name,
        .shared_secret = cfg.shared_secret,
    });

    var resp_buf: [@sizeOf(HandshakeResponse)]u8 = undefined;
    try readFull(fd, &resp_buf);
    const resp = std.mem.bytesToValue(HandshakeResponse, &resp_buf);
    if (resp.magic != HANDSHAKE_MAGIC) return error.BadHandshake;
    if (resp.status != @intFromEnum(HandshakeStatus.accepted)) return error.BackupRefused;

    const meta_len = try readLen(fd);
    if (meta_len < @sizeOf(snapshot.SnapshotHeader) or meta_len > 4096) return error.BadFrame;
    var meta_buf: [4096]u8 = undefined;
    try readFull(fd, meta_buf[0..meta_len]);
    if (try readCrc(fd) != std.hash.crc.Crc32.hash(meta_buf[0..meta_len])) {
        return error.BackupChecksumMismatch;
    }

    const meta = std.mem.bytesToValue(snapshot.SnapshotHeader, meta_buf[0..@sizeOf(snapshot.SnapshotHeader)]);
    if (meta.magic != snapshot.SNAP_MAGIC) return error.BadFrame;

    var dir = try Io.Dir.cwd().createDirPathOpen(io, data_dir, .{ .open_options = .{ .iterate = true } });
    defer dir.close(io);

    const store_len = try readLen(fd);
    if (store_len > MAX_BASE_BACKUP_LEN) return error.BadFrame;
    // An empty or truncated store announced with its honest CRC would otherwise pass every check
    // and replace the replica's store, deleting its WAL with it.
    if (store_len < MIN_BASE_BACKUP_LEN) return error.BadFrame;

    errdefer dir.deleteFile(io, "store.dat.part") catch {};
    try receiveFile(io, fd, dir, "store.dat.part", store_len);

    errdefer dir.deleteFile(io, "snapshot.meta.part") catch {};
    {
        const meta_file = try dir.createFile(io, "snapshot.meta.part", .{ .truncate = true });
        defer meta_file.close(io);
        try meta_file.writePositionalAll(io, meta_buf[0..meta_len], 0);
        try meta_file.sync(io);
    }

    dir.deleteFile(io, "wal.bin") catch |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    };
    try Io.Dir.rename(dir, "store.dat.part", dir, "store.dat", io);
    try Io.Dir.rename(dir, "snapshot.meta.part", dir, "snapshot.meta", io);
    try sys.fsync(dir.handle);

    return .{ .wal_sequence = meta.wal_sequence };
}

const OutgoingHandshake = struct {
    magic: u32,
    start_lsn: u64,
    replica_name: [REPLICA_NAME_LEN]u8,
    shared_secret: ?[SHARED_SECRET_LEN]u8,
};

fn writeHandshake(fd: sys.fd_t, handshake: OutgoingHandshake) !void {
    const req = HandshakeRequest{
        .magic = handshake.magic,
        .version = if (handshake.shared_secret == null) PROTOCOL_VERSION else AUTHENTICATED_PROTOCOL_VERSION,
        .start_lsn = handshake.start_lsn,
        .replica_name = handshake.replica_name,
    };
    try writeFull(fd, std.mem.asBytes(&req));
    if (handshake.shared_secret) |secret| try writeFull(fd, &secret);
}

fn readLen(fd: sys.fd_t) !u64 {
    var len_buf: [8]u8 = undefined;
    try readFull(fd, &len_buf);
    return std.mem.readInt(u64, &len_buf, .little);
}

fn readCrc(fd: sys.fd_t) !u32 {
    var crc_buf: [4]u8 = undefined;
    try readFull(fd, &crc_buf);
    return std.mem.readInt(u32, &crc_buf, .little);
}

fn writeCrc(fd: sys.fd_t, value: u32) !void {
    var crc_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &crc_buf, value, .little);
    try writeFull(fd, &crc_buf);
}

fn writeLen(fd: sys.fd_t, len: u64) !void {
    var len_buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &len_buf, len, .little);
    try writeFull(fd, &len_buf);
}

fn sendFile(io: Io, fd: sys.fd_t, path: []const u8) !void {
    const file = try Io.Dir.cwd().openFile(io, path, .{ .mode = .read_only });
    defer file.close(io);

    const size = (try file.stat(io)).size;
    try writeLen(fd, size);

    var crc = std.hash.crc.Crc32.init();
    var chunk: [64 * 1024]u8 = undefined;
    var remaining: u64 = size;
    var offset: u64 = 0;
    while (remaining > 0) {
        const want: usize = @intCast(@min(remaining, chunk.len));
        const n = try file.readPositionalAll(io, chunk[0..want], offset);
        if (n == 0) return error.ConnectionClosed;
        crc.update(chunk[0..n]);
        try writeFull(fd, chunk[0..n]);
        remaining -= n;
        offset += n;
    }

    try writeCrc(fd, crc.final());
}

fn receiveFile(io: Io, fd: sys.fd_t, dir: Io.Dir, name: []const u8, len: u64) !void {
    std.debug.assert(len <= MAX_BASE_BACKUP_LEN);
    std.debug.assert(len >= MIN_BASE_BACKUP_LEN);
    const file = try dir.createFile(io, name, .{ .truncate = true });
    defer file.close(io);

    // The copy lands beside the live store, so the replica needs room for both. Reserve the
    // leader's announced length up front: a disk that cannot hold it fails here with
    // NoSpaceLeft before any byte is streamed, and the space cannot vanish mid-transfer.
    if (len > 0) {
        sys.fallocate(file.handle, len) catch |err| switch (err) {
            error.OperationNotSupported => {},
            else => return err,
        };
    }

    var crc = std.hash.crc.Crc32.init();
    var chunk: [64 * 1024]u8 = undefined;
    var remaining: u64 = len;
    var offset: u64 = 0;
    while (remaining > 0) {
        const want: usize = @intCast(@min(remaining, chunk.len));
        try readFull(fd, chunk[0..want]);
        crc.update(chunk[0..want]);
        try file.writePositionalAll(io, chunk[0..want], offset);
        remaining -= want;
        offset += want;
    }

    if (try readCrc(fd) != crc.final()) return error.BackupChecksumMismatch;

    try file.sync(io);
}

fn setSockTimeout(fd: sys.fd_t, opt: u32, ms: u64) void {
    const tv = std.os.linux.timeval{
        .sec = @intCast(ms / 1000),
        .usec = @intCast((ms % 1000) * 1000),
    };
    sys.setsockopt(fd, sys.SOL.SOCKET, opt, std.mem.asBytes(&tv)) catch {};
}

fn setSockTimeouts(fd: sys.fd_t, ms: u64) void {
    setSockTimeout(fd, sys.SO.RCVTIMEO, ms);
    setSockTimeout(fd, sys.SO.SNDTIMEO, ms);
}

fn setNoDelay(fd: sys.fd_t) void {
    const one: c_int = 1;
    sys.setsockopt(fd, sys.IPPROTO.TCP, sys.TCP.NODELAY, std.mem.asBytes(&one)) catch {};
}

fn buildReplicaName(replica_name: []const u8) error{ReplicaNameTooLong}![REPLICA_NAME_LEN]u8 {
    if (replica_name.len > REPLICA_NAME_LEN) return error.ReplicaNameTooLong;
    var name: [REPLICA_NAME_LEN]u8 = @splat(0);
    @memcpy(name[0..replica_name.len], replica_name);
    return name;
}

fn writeFull(fd: sys.fd_t, bytes: []const u8) !void {
    var off: usize = 0;
    while (off < bytes.len) {
        const n = try sys.write(fd, bytes[off..]);
        if (n == 0) return error.ConnectionClosed;
        off += n;
    }
}

fn readFull(fd: sys.fd_t, buf: []u8) !void {
    var off: usize = 0;
    while (off < buf.len) {
        const n = try sys.read(fd, buf[off..]);
        if (n == 0) return error.ConnectionClosed;
        off += n;
    }
}

fn inputPending(fd: sys.fd_t) !bool {
    var fds = [_]sys.pollfd{.{ .fd = fd, .events = sys.POLL.IN, .revents = 0 }};
    const n = try sys.poll(&fds, 0);
    return n > 0;
}

const engine = @import("engine.zig");
const commit_path = @import("commit.zig");
const codec = @import("codec.zig");

const test_schema = engine.schema(.{
    .magic = 0x5A52504C,
    .format_version = 1,
    .indexes = .{
        .{ .name = "by_id", .key = .u64 },
    },
    .memtable_indexes = &.{},
    .counters = &.{},
});

const TestStore = engine.Engine(test_schema);

const TestRecord = struct {
    id: u64,
    value: u8,
};

const test_op: u8 = 1;

fn serializeTestRecord(allocator: std.mem.Allocator, rec: TestRecord) anyerror![]u8 {
    const buf = try allocator.alloc(u8, 9);
    @memcpy(buf[0..8], &codec.encodeU64(rec.id));
    buf[8] = rec.value;
    return buf;
}

fn applyLeaderRecord(ctx: *anyopaque, rec: TestRecord) anyerror!void {
    const store: *TestStore = @ptrCast(@alignCast(ctx));
    try store.tree("by_id").insert(&codec.encodeU64(rec.id), &.{rec.value});
}

fn applyReplicaEntry(ctx: *anyopaque, entry: wal_replay.ReplayEntry) anyerror!void {
    const store: *TestStore = @ptrCast(@alignCast(ctx));
    if (entry.op_code != test_op or entry.data.len < 9) return error.UnknownReplicatedOp;
    try store.tree("by_id").insert(entry.data[0..8], entry.data[8..]);
}

fn commitTestRecord(store: *TestStore, id: u64, value: u8) !void {
    try commit_path.commit(TestRecord, store, test_op, .{ .id = id, .value = value }, store, serializeTestRecord, applyLeaderRecord);
}

fn tmpDirPath(allocator: std.mem.Allocator, tmp: *std.testing.TmpDir) ![]u8 {
    var buf: [Io.Dir.max_path_bytes]u8 = undefined;
    const len = try tmp.dir.realPathFile(std.testing.io, ".", &buf);
    return allocator.dupe(u8, buf[0..len]);
}

fn openStore(allocator: std.mem.Allocator, tmp: *std.testing.TmpDir) !*TestStore {
    const path = try tmpDirPath(allocator, tmp);
    errdefer allocator.free(path);
    return TestStore.init(std.testing.io, allocator, .{ .data_dir = path, .cache_size_mb = 16 });
}

fn closeStore(store: *TestStore) void {
    const allocator = store.allocator;
    const data_dir = store.config.data_dir;
    store.deinit();
    allocator.free(data_dir);
}

const POLL_INTERVAL_NS = 10 * std.time.ns_per_ms;
const MAX_POLLS = 1000;

fn sleepNs(ns: u64) void {
    std.testing.io.sleep(.fromNanoseconds(@intCast(ns)), .awake) catch {};
}

fn connectLocal(port: u16) !Io.net.Stream {
    const address: Io.net.IpAddress = .{ .ip4 = .loopback(port) };
    return address.connect(std.testing.io, .{ .mode = .stream });
}

fn localReceiverConfig(hub: *Hub) ReceiverConfig {
    return .{
        .leader_address = .{ 127, 0, 0, 1 },
        .leader_port = hub.port(),
        .replica_name = "test-replica",
    };
}

fn waitForPhase(recv: *Receiver, phase: ReplicaPhase) !void {
    var polls: usize = 0;
    while (recv.status().phase != phase) : (polls += 1) {
        if (polls >= MAX_POLLS) return error.PhaseTimeout;
        sleepNs(POLL_INTERVAL_NS);
    }
}

fn waitForApplied(recv: *Receiver, lsn: u64) !void {
    var polls: usize = 0;
    while (recv.status().last_applied_lsn < lsn) : (polls += 1) {
        if (polls >= MAX_POLLS) return error.ApplyTimeout;
        sleepNs(POLL_INTERVAL_NS);
    }
}

test "leader streams committed entries to a connected follower" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();
    var tmp_follower = std.testing.tmpDir(.{});
    defer tmp_follower.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{});
    defer hub.stop();

    const follower = try openStore(allocator, &tmp_follower);
    defer closeStore(follower);
    const recv = try Receiver.start(std.testing.io, allocator, try follower.replicaHost(follower, applyReplicaEntry), localReceiverConfig(hub));
    defer recv.stop();

    const total: u64 = 50;
    var i: u64 = 1;
    while (i <= total) : (i += 1) {
        try commitTestRecord(leader, i, @intCast(i % 251));
    }

    try waitForApplied(recv, total);

    var value_buf: [16]u8 = undefined;
    i = 1;
    while (i <= total) : (i += 1) {
        const found = try follower.tree("by_id").search(&codec.encodeU64(i), &value_buf);
        try std.testing.expect(found != null);
        try std.testing.expectEqual(@as(u8, @intCast(i % 251)), found.?[0]);
    }

    var follower_stats: [4]FollowerStatus = undefined;
    var polls: usize = 0;
    while (true) : (polls += 1) {
        const hub_status = hub.status(&follower_stats);
        if (hub_status.follower_count == 1 and follower_stats[0].durable_ack >= total) break;
        if (polls >= MAX_POLLS) return error.AckTimeout;
        sleepNs(POLL_INTERVAL_NS);
    }
}

test "commit on a read-only replica fails with ReadOnlyReplica" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const store = try openStore(allocator, &tmp);
    defer closeStore(store);

    store.demote();
    try std.testing.expectError(error.ReadOnlyReplica, commitTestRecord(store, 1, 1));

    try store.promote();
    try commitTestRecord(store, 1, 1);
}

test "promotion: a caught-up follower accepts commits with a continuing LSN" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();
    var tmp_follower = std.testing.tmpDir(.{});
    defer tmp_follower.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{});
    defer hub.stop();

    const follower = try openStore(allocator, &tmp_follower);
    defer closeStore(follower);
    const recv = try Receiver.start(std.testing.io, allocator, try follower.replicaHost(follower, applyReplicaEntry), localReceiverConfig(hub));

    const total: u64 = 5;
    var i: u64 = 1;
    while (i <= total) : (i += 1) {
        try commitTestRecord(leader, i, @intCast(i));
    }
    waitForApplied(recv, total) catch |err| {
        recv.stop();
        return err;
    };

    recv.stop();
    try follower.promote();

    try commitTestRecord(follower, 100, 42);
    try std.testing.expectEqual(total + 1, follower.wal_writer.?.getSequence());
}

test "sync_standbys=1: commit blocks until a follower acks through the gate" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();
    var tmp_follower = std.testing.tmpDir(.{});
    defer tmp_follower.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{
        .sync_standbys = 1,
        .commit_gate = leader.syncGate(),
    });
    defer hub.stop();
    leader.setCommitGate(leader.syncGate());
    defer leader.setCommitGate(null);

    const GatedCommit = struct {
        store: *TestStore,
        done: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
        failed: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

        fn run(self: *@This()) void {
            commitTestRecord(self.store, 1, 1) catch {
                self.failed.store(true, .release);
            };
            self.done.store(true, .release);
        }
    };

    var gated = GatedCommit{ .store = leader };
    const committer = try std.Thread.spawn(.{}, GatedCommit.run, .{&gated});

    sleepNs(150 * std.time.ns_per_ms);
    try std.testing.expect(!gated.done.load(.acquire));

    const follower = try openStore(allocator, &tmp_follower);
    defer closeStore(follower);
    const recv = try Receiver.start(std.testing.io, allocator, try follower.replicaHost(follower, applyReplicaEntry), localReceiverConfig(hub));
    defer recv.stop();

    var polls: usize = 0;
    while (!gated.done.load(.acquire)) : (polls += 1) {
        if (polls >= MAX_POLLS) {
            leader.syncGate().close();
            committer.join();
            return error.QuorumTimeout;
        }
        sleepNs(POLL_INTERVAL_NS);
    }
    committer.join();

    try std.testing.expect(!gated.failed.load(.acquire));
    try std.testing.expect(leader.syncGate().current() >= 1);
}

test "a follower ahead of the leader parks in the diverged phase" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();
    var tmp_follower = std.testing.tmpDir(.{});
    defer tmp_follower.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{});
    defer hub.stop();

    const follower = try openStore(allocator, &tmp_follower);
    defer closeStore(follower);
    try commitTestRecord(follower, 1, 1);
    try commitTestRecord(follower, 2, 2);
    try commitTestRecord(follower, 3, 3);

    const recv = try Receiver.start(std.testing.io, allocator, try follower.replicaHost(follower, applyReplicaEntry), localReceiverConfig(hub));
    defer recv.stop();

    try waitForPhase(recv, .diverged);
}

test "a follower behind a truncated WAL parks in needs_rebootstrap" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();
    var tmp_follower = std.testing.tmpDir(.{});
    defer tmp_follower.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);

    try commitTestRecord(leader, 1, 1);
    try commitTestRecord(leader, 2, 2);
    try commitTestRecord(leader, 3, 3);
    _ = try snapshot.forceSnapshot(leader.snapshotHost());

    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{});
    defer hub.stop();

    const follower = try openStore(allocator, &tmp_follower);
    defer closeStore(follower);
    const recv = try Receiver.start(std.testing.io, allocator, try follower.replicaHost(follower, applyReplicaEntry), localReceiverConfig(hub));
    defer recv.stop();

    try waitForPhase(recv, .needs_rebootstrap);
}

test "retain floor blocks checkpoint truncation while a connected follower lags" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{});
    defer hub.stop();

    const conn = try connectLocal(hub.port());
    defer conn.close(std.testing.io);

    var name: [REPLICA_NAME_LEN]u8 = @splat(0);
    @memcpy(name[0..4], "lazy");
    const req = HandshakeRequest{
        .magic = HANDSHAKE_MAGIC,
        .version = PROTOCOL_VERSION,
        .start_lsn = 0,
        .replica_name = name,
    };
    try writeFull(conn.socket.handle, std.mem.asBytes(&req));

    var resp_buf: [@sizeOf(HandshakeResponse)]u8 = undefined;
    try readFull(conn.socket.handle, &resp_buf);
    const resp = std.mem.bytesToValue(HandshakeResponse, &resp_buf);
    try std.testing.expectEqual(@intFromEnum(HandshakeStatus.accepted), resp.status);

    try commitTestRecord(leader, 1, 1);
    try commitTestRecord(leader, 2, 2);

    try std.testing.expectError(error.WalRetainedByReplica, leader.wal_writer.?.truncateAfterCheckpoint());
}

test "base backup bootstraps a fresh replica that then streams" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();
    var tmp_follower = std.testing.tmpDir(.{});
    defer tmp_follower.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{});
    defer hub.stop();

    const base_total: u64 = 20;
    var i: u64 = 1;
    while (i <= base_total) : (i += 1) {
        try commitTestRecord(leader, i, @intCast(i));
    }

    const follower_dir = try tmpDirPath(allocator, &tmp_follower);
    var follower_dir_owned = true;
    defer if (follower_dir_owned) allocator.free(follower_dir);

    const info = try fetchBaseBackup(std.testing.io, allocator, localReceiverConfig(hub), follower_dir);
    try std.testing.expectEqual(base_total, info.wal_sequence);

    const follower = try TestStore.init(std.testing.io, allocator, .{ .data_dir = follower_dir, .cache_size_mb = 16 });
    follower_dir_owned = false;
    defer closeStore(follower);

    try std.testing.expectEqual(base_total, follower.wal_writer.?.getSequence());

    var value_buf: [16]u8 = undefined;
    i = 1;
    while (i <= base_total) : (i += 1) {
        const found = try follower.tree("by_id").search(&codec.encodeU64(i), &value_buf);
        try std.testing.expect(found != null);
    }

    const recv = try Receiver.start(std.testing.io, allocator, try follower.replicaHost(follower, applyReplicaEntry), localReceiverConfig(hub));
    defer recv.stop();

    const total: u64 = base_total + 5;
    i = base_total + 1;
    while (i <= total) : (i += 1) {
        try commitTestRecord(leader, i, @intCast(i));
    }

    try waitForApplied(recv, total);

    i = base_total + 1;
    while (i <= total) : (i += 1) {
        const found = try follower.tree("by_id").search(&codec.encodeU64(i), &value_buf);
        try std.testing.expect(found != null);
    }
}

test "base backup is refused by a hub without a snapshot host" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();
    var tmp_follower = std.testing.tmpDir(.{});
    defer tmp_follower.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);

    var host = try leader.primaryHost();
    host.snapshot_host = null;
    const hub = try Hub.start(std.testing.io, allocator, host, .{});
    defer hub.stop();

    const follower_dir = try tmpDirPath(allocator, &tmp_follower);
    defer allocator.free(follower_dir);

    try std.testing.expectError(error.BackupRefused, fetchBaseBackup(std.testing.io, allocator, localReceiverConfig(hub), follower_dir));
}

test "CommitGate advances monotonically, releases waiters, and fails closed" {
    var gate = CommitGate{ .io = std.testing.io };

    try std.testing.expectEqual(@as(u64, 0), gate.current());

    gate.advance(5);
    gate.advance(3);
    try std.testing.expectEqual(@as(u64, 5), gate.current());
    try gate.awaitQuorum(5);

    const Waiter = struct {
        gate: *CommitGate,
        target: u64,
        result: ?error{ReplicationStopped} = null,

        fn run(self: *@This()) void {
            self.gate.awaitQuorum(self.target) catch |err| {
                self.result = err;
                return;
            };
        }
    };

    var released = Waiter{ .gate = &gate, .target = 10 };
    const t1 = try std.Thread.spawn(.{}, Waiter.run, .{&released});
    gate.advance(10);
    t1.join();
    try std.testing.expectEqual(@as(?error{ReplicationStopped}, null), released.result);

    var stopped = Waiter{ .gate = &gate, .target = 20 };
    const t2 = try std.Thread.spawn(.{}, Waiter.run, .{&stopped});
    gate.close();
    t2.join();
    try std.testing.expectEqual(@as(?error{ReplicationStopped}, error.ReplicationStopped), stopped.result);

    try std.testing.expectError(error.ReplicationStopped, gate.awaitQuorum(11));
}

test "awaitQuorumTimeout: satisfied returns, unmet times out, zero means unbounded, closed still wins" {
    var gate = CommitGate{ .io = std.testing.io };

    gate.advance(5);
    try gate.awaitQuorumTimeout(5, 10 * std.time.ns_per_ms);

    const started = Io.Clock.awake.now(std.testing.io);
    try std.testing.expectError(error.QuorumTimeout, gate.awaitQuorumTimeout(9, 20 * std.time.ns_per_ms));
    try std.testing.expect(started.untilNow(std.testing.io, .awake).toNanoseconds() >= 15 * std.time.ns_per_ms);

    const Bg = struct {
        gate: *CommitGate,
        fn advanceLate(self: *@This()) void {
            sleepNs(15 * std.time.ns_per_ms);
            self.gate.advance(9);
        }
        fn closeLate(self: *@This()) void {
            sleepNs(15 * std.time.ns_per_ms);
            self.gate.close();
        }
    };

    var adv = Bg{ .gate = &gate };
    const t1 = try std.Thread.spawn(.{}, Bg.advanceLate, .{&adv});
    try gate.awaitQuorumTimeout(9, 0);
    t1.join();

    gate.advance(9);
    var clo = Bg{ .gate = &gate };
    const t2 = try std.Thread.spawn(.{}, Bg.closeLate, .{&clo});
    try std.testing.expectError(error.ReplicationStopped, gate.awaitQuorumTimeout(50, 5 * std.time.ns_per_s));
    t2.join();
}

test "promote refuses while the receiver is streaming" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();
    var tmp_follower = std.testing.tmpDir(.{});
    defer tmp_follower.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{});
    defer hub.stop();

    const follower = try openStore(allocator, &tmp_follower);
    defer closeStore(follower);
    const recv = try Receiver.start(std.testing.io, allocator, try follower.replicaHost(follower, applyReplicaEntry), localReceiverConfig(hub));

    waitForPhase(recv, .streaming) catch |err| {
        recv.stop();
        return err;
    };

    try std.testing.expectError(error.ReplicaStillStreaming, follower.promote());

    recv.stop();
    try follower.promote();
    try commitTestRecord(follower, 1, 1);
}

test "commits against a stopped hub fail with ReplicationStopped on the store-owned gate" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);

    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{
        .sync_standbys = 1,
        .commit_gate = leader.syncGate(),
    });
    leader.setCommitGate(leader.syncGate());
    defer leader.setCommitGate(null);

    const GatedCommit = struct {
        store: *TestStore,
        result: std.atomic.Value(u8) = std.atomic.Value(u8).init(0),

        fn run(self: *@This()) void {
            commitTestRecord(self.store, 1, 1) catch |err| {
                self.result.store(if (err == error.ReplicationStopped) 1 else 2, .release);
                return;
            };
            self.result.store(3, .release);
        }
    };

    var gated = GatedCommit{ .store = leader };
    const committer = try std.Thread.spawn(.{}, GatedCommit.run, .{&gated});

    sleepNs(100 * std.time.ns_per_ms);
    try std.testing.expectEqual(@as(u8, 0), gated.result.load(.acquire));

    hub.stop();
    committer.join();
    try std.testing.expectEqual(@as(u8, 1), gated.result.load(.acquire));

    try std.testing.expectError(error.ReplicationStopped, commitTestRecord(leader, 2, 2));
}

test "a reaped follower does not block the next registration" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{});
    defer hub.stop();

    const req = HandshakeRequest{
        .magic = HANDSHAKE_MAGIC,
        .version = PROTOCOL_VERSION,
        .start_lsn = 0,
        .replica_name = try buildReplicaName("first"),
    };

    {
        const conn = try connectLocal(hub.port());
        try writeFull(conn.socket.handle, std.mem.asBytes(&req));
        var resp_buf: [@sizeOf(HandshakeResponse)]u8 = undefined;
        try readFull(conn.socket.handle, &resp_buf);
        conn.close(std.testing.io);
    }

    var follower_stats: [4]FollowerStatus = undefined;
    var polls: usize = 0;
    while (hub.status(&follower_stats).follower_count != 0) : (polls += 1) {
        if (polls >= MAX_POLLS) return error.ReapTimeout;
        sleepNs(POLL_INTERVAL_NS);
    }

    const conn2 = try connectLocal(hub.port());
    defer conn2.close(std.testing.io);
    try writeFull(conn2.socket.handle, std.mem.asBytes(&req));
    var resp_buf: [@sizeOf(HandshakeResponse)]u8 = undefined;
    try readFull(conn2.socket.handle, &resp_buf);
    const resp = std.mem.bytesToValue(HandshakeResponse, &resp_buf);
    try std.testing.expectEqual(@intFromEnum(HandshakeStatus.accepted), resp.status);
}

test "a hub binds loopback unless told otherwise" {
    const cfg = HubConfig{};
    try std.testing.expectEqual([4]u8{ 127, 0, 0, 1 }, cfg.bind_address);
}

fn rawHandshake(fd: sys.fd_t, name: []const u8) !HandshakeResponse {
    const req = HandshakeRequest{
        .magic = HANDSHAKE_MAGIC,
        .version = PROTOCOL_VERSION,
        .start_lsn = 0,
        .replica_name = try buildReplicaName(name),
    };
    try writeFull(fd, std.mem.asBytes(&req));
    var resp_buf: [@sizeOf(HandshakeResponse)]u8 = undefined;
    try readFull(fd, &resp_buf);
    return std.mem.bytesToValue(HandshakeResponse, &resp_buf);
}

test "idle sockets on the replication port do not delay another follower's handshake" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{});
    defer hub.stop();

    var idle: [3]Io.net.Stream = undefined;
    for (&idle) |*stream| stream.* = try connectLocal(hub.port());
    defer for (idle) |stream| stream.close(std.testing.io);
    sleepNs(50 * std.time.ns_per_ms);

    const prompt = try connectLocal(hub.port());
    defer prompt.close(std.testing.io);
    const started = Io.Clock.awake.now(std.testing.io);
    const resp = try rawHandshake(prompt.socket.handle, "prompt");
    const elapsed_ms = @divTrunc(started.untilNow(std.testing.io, .awake).toNanoseconds(), std.time.ns_per_ms);

    try std.testing.expectEqual(@intFromEnum(HandshakeStatus.accepted), resp.status);
    try std.testing.expect(elapsed_ms < 2000);
}

test "a handshake drip-fed one byte at a time is cut off at its deadline" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{});
    defer hub.stop();

    const drip = try connectLocal(hub.port());
    defer drip.close(std.testing.io);
    const fd = drip.socket.handle;

    const started = Io.Clock.awake.now(std.testing.io);
    var closed_by_hub = false;
    for (0..@sizeOf(HandshakeRequest) - 1) |_| {
        _ = std.os.linux.sendto(fd, "Z", 1, std.os.linux.MSG.NOSIGNAL, null, 0);
        var fds = [_]sys.pollfd{.{ .fd = fd, .events = sys.POLL.IN, .revents = 0 }};
        if (try sys.poll(&fds, 1000) > 0) {
            closed_by_hub = true;
            break;
        }
        if (started.untilNow(std.testing.io, .awake).toNanoseconds() > 10 * std.time.ns_per_s) break;
    }
    const elapsed_ms = @divTrunc(started.untilNow(std.testing.io, .awake).toNanoseconds(), std.time.ns_per_ms);

    try std.testing.expect(closed_by_hub);
    try std.testing.expect(elapsed_ms < HANDSHAKE_TIMEOUT_MS + 2000);
}

test "a base backup request while another is running is refused at once instead of queueing" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();
    var tmp_follower = std.testing.tmpDir(.{});
    defer tmp_follower.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{});
    defer hub.stop();

    const follower_dir = try tmpDirPath(allocator, &tmp_follower);
    defer allocator.free(follower_dir);

    hub.backup_mutex.lockUncancelable(std.testing.io);
    defer hub.backup_mutex.unlock(std.testing.io);
    try std.testing.expectError(error.BackupRefused, fetchBaseBackup(std.testing.io, allocator, localReceiverConfig(hub), follower_dir));
}

test "a hub refuses to listen on a non-loopback address without a shared secret" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);

    try std.testing.expectError(error.UnauthenticatedBind, Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{
        .bind_address = .{ 0, 0, 0, 0 },
    }));
}

test "a hub with a shared secret serves only followers that present it" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();
    var tmp_follower = std.testing.tmpDir(.{});
    defer tmp_follower.cleanup();
    var tmp_backup = std.testing.tmpDir(.{});
    defer tmp_backup.cleanup();

    const secret: [SHARED_SECRET_LEN]u8 = @splat(0x5e);
    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{
        .bind_address = .{ 0, 0, 0, 0 },
        .shared_secret = secret,
    });
    defer hub.stop();
    try commitTestRecord(leader, 1, 1);

    {
        const conn = try connectLocal(hub.port());
        defer conn.close(std.testing.io);
        const resp = try rawHandshake(conn.socket.handle, "no-secret");
        try std.testing.expectEqual(@intFromEnum(HandshakeStatus.rejected), resp.status);
        try std.testing.expectEqual(@as(u64, 0), resp.durable_lsn);
    }
    {
        const conn = try connectLocal(hub.port());
        defer conn.close(std.testing.io);
        const wrong: [SHARED_SECRET_LEN]u8 = @splat(0x5f);
        try writeHandshake(conn.socket.handle, .{
            .magic = HANDSHAKE_MAGIC,
            .start_lsn = 0,
            .replica_name = try buildReplicaName("wrong-secret"),
            .shared_secret = wrong,
        });
        var resp_buf: [@sizeOf(HandshakeResponse)]u8 = undefined;
        try readFull(conn.socket.handle, &resp_buf);
        const resp = std.mem.bytesToValue(HandshakeResponse, &resp_buf);
        try std.testing.expectEqual(@intFromEnum(HandshakeStatus.rejected), resp.status);
    }

    var with_secret = localReceiverConfig(hub);
    with_secret.shared_secret = secret;
    {
        const follower = try openStore(allocator, &tmp_follower);
        defer closeStore(follower);
        const recv = try Receiver.start(std.testing.io, allocator, try follower.replicaHost(follower, applyReplicaEntry), with_secret);
        defer recv.stop();
        try waitForApplied(recv, 1);
    }

    const backup_dir = try tmpDirPath(allocator, &tmp_backup);
    defer allocator.free(backup_dir);
    try std.testing.expectError(error.BackupRefused, fetchBaseBackup(std.testing.io, allocator, localReceiverConfig(hub), backup_dir));
    try std.testing.expectEqual(@as(u64, 1), (try fetchBaseBackup(std.testing.io, allocator, with_secret, backup_dir)).wal_sequence);
}

test "an ack beyond the leader's durable LSN drops the follower and never reaches the quorum gate" {
    const allocator = std.testing.allocator;
    var tmp_leader = std.testing.tmpDir(.{});
    defer tmp_leader.cleanup();

    const leader = try openStore(allocator, &tmp_leader);
    defer closeStore(leader);
    try commitTestRecord(leader, 1, 1);
    const hub = try Hub.start(std.testing.io, allocator, try leader.primaryHost(), .{
        .sync_standbys = 1,
        .commit_gate = leader.syncGate(),
    });
    defer hub.stop();

    const conn = try connectLocal(hub.port());
    defer conn.close(std.testing.io);
    const fd = conn.socket.handle;
    const resp = try rawHandshake(fd, "forger");
    try std.testing.expectEqual(@intFromEnum(HandshakeStatus.accepted), resp.status);

    var forged: [17]u8 = undefined;
    forged[0] = MSG_ACK;
    std.mem.writeInt(u64, forged[1..9], std.math.maxInt(u64), .little);
    std.mem.writeInt(u64, forged[9..17], std.math.maxInt(u64), .little);
    try writeFull(fd, &forged);

    var follower_stats: [4]FollowerStatus = undefined;
    var polls: usize = 0;
    while (hub.status(&follower_stats).follower_count != 0) : (polls += 1) {
        if (polls >= 200) break;
        sleepNs(POLL_INTERVAL_NS);
    }

    try std.testing.expectEqual(@as(usize, 0), hub.status(&follower_stats).follower_count);
    try std.testing.expect(leader.syncGate().current() <= leader.wal_writer.?.durableBoundary().sequence);
}

const TruncatingLeader = struct {
    listen_fd: sys.fd_t,
    meta: [@sizeOf(snapshot.SnapshotHeader)]u8,
    store_len: u64 = 1 << 30,

    fn serveHalfABackup(self: *TruncatingLeader) void {
        const fd = sys.accept4(self.listen_fd, null, null, sys.SOCK.CLOEXEC) catch return;
        defer sys.close(fd);
        self.sendMetaAndLength(fd) catch return;
        const junk: [100 * 1024]u8 = @splat(0xAB);
        writeFull(fd, &junk) catch return;
    }

    /// Sends a complete backup of `store_len` junk bytes (at most a page) with their honest CRC,
    /// so only the length itself can make the replica refuse it.
    fn serveShortBackup(self: *TruncatingLeader) void {
        const fd = sys.accept4(self.listen_fd, null, null, sys.SOCK.CLOEXEC) catch return;
        defer sys.close(fd);
        self.sendMetaAndLength(fd) catch return;
        const junk: [page.PAGE_SIZE]u8 = @splat(0xAB);
        const body = junk[0..@intCast(self.store_len)];
        writeFull(fd, body) catch return;
        writeCrc(fd, std.hash.crc.Crc32.hash(body)) catch return;
    }

    fn sendMetaAndLength(self: *TruncatingLeader, fd: sys.fd_t) !void {
        var req: [@sizeOf(HandshakeRequest)]u8 = undefined;
        try readFull(fd, &req);
        Hub.respond(fd, .accepted, 7);
        try writeLen(fd, self.meta.len);
        try writeFull(fd, &self.meta);
        try writeCrc(fd, std.hash.crc.Crc32.hash(&self.meta));
        try writeLen(fd, self.store_len);
    }
};

fn fileSizeIn(dir: []const u8, name: []const u8) !?u64 {
    var buf: [Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&buf, "{s}/{s}", .{ dir, name });
    const file = Io.Dir.cwd().openFile(std.testing.io, path, .{ .mode = .read_only }) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer file.close(std.testing.io);
    return (try file.stat(std.testing.io)).size;
}

test "a base backup that fails mid-transfer leaves the replica's existing store intact" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmpDirPath(allocator, &tmp);
    defer allocator.free(dir);

    {
        const store = try TestStore.init(std.testing.io, allocator, .{ .data_dir = dir, .cache_size_mb = 16 });
        defer store.deinit();
        for (1..6) |i| try commitTestRecord(store, i, 1);
    }
    const store_size = try fileSizeIn(dir, "store.dat");
    const wal_size = try fileSizeIn(dir, "wal.bin");

    const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var server = try address.listen(std.testing.io, .{ .reuse_address = true });
    defer server.deinit(std.testing.io);
    var leader = TruncatingLeader{ .listen_fd = server.socket.handle, .meta = undefined };
    const header = snapshot.SnapshotHeader{ .wal_sequence = 7, .timestamp = 0, .page_count = 1 };
    @memcpy(&leader.meta, std.mem.asBytes(&header));
    const thread = try std.Thread.spawn(.{}, TruncatingLeader.serveHalfABackup, .{&leader});

    const cfg = ReceiverConfig{
        .leader_address = .{ 127, 0, 0, 1 },
        .leader_port = server.socket.address.getPort(),
        .replica_name = "r",
        .ack_timeout_ms = 1500,
    };
    const result = fetchBaseBackup(std.testing.io, allocator, cfg, dir);
    thread.join();
    try std.testing.expect(std.meta.isError(result));

    try std.testing.expectEqual(store_size, try fileSizeIn(dir, "store.dat"));
    try std.testing.expectEqual(wal_size, try fileSizeIn(dir, "wal.bin"));
    try std.testing.expectEqual(@as(?u64, null), try fileSizeIn(dir, "store.dat.part"));

    const reopened = try TestStore.init(std.testing.io, allocator, .{ .data_dir = dir, .cache_size_mb = 16 });
    defer reopened.deinit();
    var value_buf: [16]u8 = undefined;
    try std.testing.expect(try reopened.tree("by_id").search(&codec.encodeU64(5), &value_buf) != null);
}

test "a base backup larger than the replica's free space is refused before it streams" {
    // Goal: a leader announcing a store the replica's disk cannot hold beside the live one
    // must fail with NoSpaceLeft up front, not after streaming into a filling disk. Method: a
    // fake leader announces 8 TiB, more than any test disk has free and below ext4's 16 TiB
    // file limit; the fetch must return NoSpaceLeft and leave no .part file behind.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmpDirPath(allocator, &tmp);
    defer allocator.free(dir);

    const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var server = try address.listen(std.testing.io, .{ .reuse_address = true });
    defer server.deinit(std.testing.io);
    var leader = TruncatingLeader{ .listen_fd = server.socket.handle, .meta = undefined, .store_len = 8 << 40 };
    const header = snapshot.SnapshotHeader{ .wal_sequence = 7, .timestamp = 0, .page_count = 1 };
    @memcpy(&leader.meta, std.mem.asBytes(&header));
    const thread = try std.Thread.spawn(.{}, TruncatingLeader.serveHalfABackup, .{&leader});

    const cfg = ReceiverConfig{
        .leader_address = .{ 127, 0, 0, 1 },
        .leader_port = server.socket.address.getPort(),
        .replica_name = "r",
        .ack_timeout_ms = 1500,
    };
    const result = fetchBaseBackup(std.testing.io, allocator, cfg, dir);
    thread.join();

    try std.testing.expectError(error.NoSpaceLeft, result);
    try std.testing.expectEqual(@as(?u64, null), try fileSizeIn(dir, "store.dat.part"));
}

test "a base backup announcing more than the largest store is refused before any disk is claimed" {
    // Goal: the announced store length is network input. Past MAX_BASE_BACKUP_LEN, and above all
    // at 2^63 or more where the signed fallocate offset cannot hold it, the fetch must fail with
    // BadFrame rather than panic, and create no .part file. Method: a fake leader sends a valid
    // snapshot.meta and then announces each such length.
    const allocator = std.testing.allocator;
    const lengths = [_]u64{ MAX_BASE_BACKUP_LEN + 1, 1 << 63, std.math.maxInt(u64) };
    for (lengths) |store_len| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const dir = try tmpDirPath(allocator, &tmp);
        defer allocator.free(dir);

        const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        var server = try address.listen(std.testing.io, .{ .reuse_address = true });
        defer server.deinit(std.testing.io);
        var leader = TruncatingLeader{ .listen_fd = server.socket.handle, .meta = undefined, .store_len = store_len };
        const header = snapshot.SnapshotHeader{ .wal_sequence = 7, .timestamp = 0, .page_count = 1 };
        @memcpy(&leader.meta, std.mem.asBytes(&header));
        const thread = try std.Thread.spawn(.{}, TruncatingLeader.serveHalfABackup, .{&leader});

        const cfg = ReceiverConfig{
            .leader_address = .{ 127, 0, 0, 1 },
            .leader_port = server.socket.address.getPort(),
            .replica_name = "r",
            .ack_timeout_ms = 1500,
        };
        const result = fetchBaseBackup(std.testing.io, allocator, cfg, dir);
        thread.join();

        try std.testing.expectError(error.BadFrame, result);
        try std.testing.expectEqual(@as(?u64, null), try fileSizeIn(dir, "store.dat.part"));
    }
}

test "a base backup shorter than a store's header page is refused and the replica keeps its store" {
    // Goal: an empty or truncated store announced with its honest CRC must not replace the
    // replica's store or delete its WAL. Method: build a replica store, have a fake leader send a
    // complete backup of 0 bytes and of one byte short of a page, each with its matching CRC, and
    // check the fetch fails with BadFrame and leaves store.dat and wal.bin as they were.
    const allocator = std.testing.allocator;
    const lengths = [_]u64{ 0, page.PAGE_SIZE - 1 };
    for (lengths) |store_len| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const dir = try tmpDirPath(allocator, &tmp);
        defer allocator.free(dir);

        {
            const store = try TestStore.init(std.testing.io, allocator, .{ .data_dir = dir, .cache_size_mb = 16 });
            defer store.deinit();
            for (1..6) |i| try commitTestRecord(store, i, 1);
        }
        const store_size = try fileSizeIn(dir, "store.dat");
        const wal_size = try fileSizeIn(dir, "wal.bin");

        const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        var server = try address.listen(std.testing.io, .{ .reuse_address = true });
        defer server.deinit(std.testing.io);
        var leader = TruncatingLeader{ .listen_fd = server.socket.handle, .meta = undefined, .store_len = store_len };
        const header = snapshot.SnapshotHeader{ .wal_sequence = 7, .timestamp = 0, .page_count = 1 };
        @memcpy(&leader.meta, std.mem.asBytes(&header));
        const thread = try std.Thread.spawn(.{}, TruncatingLeader.serveShortBackup, .{&leader});

        const cfg = ReceiverConfig{
            .leader_address = .{ 127, 0, 0, 1 },
            .leader_port = server.socket.address.getPort(),
            .replica_name = "r",
            .ack_timeout_ms = 1500,
        };
        const result = fetchBaseBackup(std.testing.io, allocator, cfg, dir);
        thread.join();

        try std.testing.expectError(error.BadFrame, result);
        try std.testing.expectEqual(store_size, try fileSizeIn(dir, "store.dat"));
        try std.testing.expectEqual(wal_size, try fileSizeIn(dir, "wal.bin"));
        try std.testing.expectEqual(@as(?u64, null), try fileSizeIn(dir, "store.dat.part"));
    }
}
