const std = @import("std");
const Io = std.Io;
const sys = @import("sys.zig");
const snapshot = @import("snapshot.zig");
const TimedCondition = @import("timed_condition.zig").TimedCondition;

const log = std.log.scoped(.wal);

const BLOCK_SIZE: usize = 4096;

const PREALLOC_SIZE: u64 = 64 * 1024 * 1024;

const PAD_BYTE: u8 = 0xFF;

const test_op: u8 = 100;

pub const WalEntryHeader = extern struct {
    sequence: u64,
    op_code: u8,
    _pad: [3]u8 = @splat(0),
    data_len: u32,
    checksum: u32,
    _pad2: [4]u8 = @splat(0),
};

comptime {
    if (@sizeOf(WalEntryHeader) != 24) @compileError("WalEntryHeader size mismatch");
}

pub const HEADER_SIZE: usize = @sizeOf(WalEntryHeader);

pub const DurableBoundary = struct {
    sequence: u64,
    offset: u64,
    truncation_epoch: u64,
};

/// A cheap, non-blocking listener the WAL fires whenever durability advances or a flush fails.
/// The async server layer registers one whose `notify` writes to per-reactor eventfds, so a parked
/// commit is woken without any thread blocking in `awaitDurable`. `notify` runs while the WAL lock
/// is held and MUST NOT block (an `EFD_NONBLOCK` eventfd write is the intended implementation).
pub const DurabilityNotifier = struct {
    ctx: *anyopaque,
    notify_fn: *const fn (ctx: *anyopaque) void,

    pub fn fire(self: DurabilityNotifier) void {
        self.notify_fn(self.ctx);
    }
};

pub const WalWriter = struct {
    io: Io,
    file: Io.File,
    sequence: u64,
    allocator: std.mem.Allocator,

    front: std.ArrayList(u8),
    back: std.ArrayList(u8),
    entry_count: u32,
    batch_size: u32,

    lock: Io.Mutex,
    flush_cond: TimedCondition,
    back_in_flight: bool,
    flush_done_cond: TimedCondition,
    pending_max_seq: u64,
    last_durable_seq: u64,
    fsync_failed: bool,
    shutdown: std.atomic.Value(bool),
    flusher_thread: ?std.Thread,

    direct_io: bool,
    direct_buf: []u8,
    write_offset: u64,
    durable_offset: u64,
    truncation_epoch: u64,
    retain_floor: std.atomic.Value(u64),
    fsync_count: std.atomic.Value(u64),

    durable_seq_pub: std.atomic.Value(u64),
    flush_failed_pub: std.atomic.Value(bool),
    notifier: ?DurabilityNotifier,

    appends_paused: bool,
    append_cond: Io.Condition,

    pub fn init(io: Io, allocator: std.mem.Allocator, dir: []const u8, batch_size: u32, base_sequence: u64, want_direct_io: bool) !WalWriter {
        const path = try Io.Dir.path.join(allocator, &.{ dir, "wal.bin" });
        defer allocator.free(path);

        const effective_batch_size: u32 = if (batch_size == 0) 32 else batch_size;

        const scan_file = try openOrCreateFile(io, path);
        const scan = scanWal(io, scan_file, allocator, effective_batch_size) catch |err| {
            scan_file.close(io);
            return err;
        };

        const file, const direct_io = blk: {
            if (want_direct_io) break :blk openWithDirect(io, path) catch |err| {
                scan_file.close(io);
                return err;
            };
            const buffered = openOrCreateFile(io, path) catch |err| {
                scan_file.close(io);
                return err;
            };
            break :blk .{ buffered, false };
        };
        errdefer file.close(io);

        const initial_offset = settleTail(io, scan_file, scan.valid_end, direct_io) catch |err| {
            scan_file.close(io);
            return err;
        };
        scan_file.close(io);

        if (direct_io) {
            sys.fallocate(file.handle, PREALLOC_SIZE) catch |err| {
                log.warn("WAL fallocate({d} MiB) failed: {} — proceeding without preallocation", .{ PREALLOC_SIZE / (1024 * 1024), err });
            };
        }

        const direct_buf = if (direct_io)
            try allocator.alignedAlloc(u8, .fromByteUnits(BLOCK_SIZE), 256 * 1024)
        else
            try allocator.alignedAlloc(u8, .fromByteUnits(BLOCK_SIZE), 0);
        errdefer allocator.free(direct_buf);

        return WalWriter{
            .io = io,
            .file = file,
            .sequence = @max(scan.last_sequence, base_sequence),
            .front = .empty,
            .back = .empty,
            .entry_count = 0,
            .batch_size = effective_batch_size,
            .lock = .init,
            .flush_cond = .{},
            .back_in_flight = false,
            .flush_done_cond = .{},
            .pending_max_seq = 0,
            .last_durable_seq = @max(scan.last_sequence, base_sequence),
            .fsync_failed = false,
            .shutdown = std.atomic.Value(bool).init(false),
            .flusher_thread = null,
            .allocator = allocator,
            .direct_io = direct_io,
            .direct_buf = direct_buf,
            .write_offset = initial_offset,
            .durable_offset = initial_offset,
            .truncation_epoch = 0,
            .retain_floor = std.atomic.Value(u64).init(std.math.maxInt(u64)),
            .fsync_count = std.atomic.Value(u64).init(0),
            .durable_seq_pub = std.atomic.Value(u64).init(@max(scan.last_sequence, base_sequence)),
            .flush_failed_pub = std.atomic.Value(bool).init(false),
            .notifier = null,
            .appends_paused = false,
            .append_cond = .init,
        };
    }

    /// Block every `append` until `resumeAppends`. The store's checkpoint pauses appends so
    /// that, once every already-appended entry has applied, no WAL entry can exist that the
    /// checkpoint does not contain. Appends in flight finish; the flusher keeps running.
    pub fn pauseAppends(self: *WalWriter) void {
        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);
        self.appends_paused = true;
    }

    /// Lift `pauseAppends` and wake every blocked `append`.
    pub fn resumeAppends(self: *WalWriter) void {
        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);
        self.appends_paused = false;
        self.append_cond.broadcast(self.io);
    }

    /// Registers the async durability listener (see `DurabilityNotifier`). Call before
    /// `startFlusher`; a single notifier serves all reactors, fanning out inside `notify`.
    pub fn setNotifier(self: *WalWriter, n: DurabilityNotifier) void {
        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);
        self.notifier = n;
    }

    /// Removes the durability listener under the lock. Because `publishDurable`/`publishFailure`
    /// fire the notifier while holding the same lock, once this returns no in-flight fire is
    /// running and none will start — the safe teardown barrier before the listener is freed.
    pub fn clearNotifier(self: *WalWriter) void {
        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);
        self.notifier = null;
    }

    /// The published durable watermark — a lock-free mirror of `last_durable_seq` for parked
    /// commits to poll on wakeup. Monotonic; may lag the locked value by one release.
    pub fn durableSeqPublished(self: *const WalWriter) u64 {
        return self.durable_seq_pub.load(.acquire);
    }

    /// Whether a flush has permanently failed — the lock-free mirror of `fsync_failed`. A parked
    /// commit at or below the failure boundary must resolve as failed, never durable.
    pub fn flushFailedPublished(self: *const WalWriter) bool {
        return self.flush_failed_pub.load(.acquire);
    }

    fn publishDurable(self: *WalWriter) void {
        self.durable_seq_pub.store(self.last_durable_seq, .release);
        if (self.notifier) |n| n.fire();
    }

    fn publishFailure(self: *WalWriter) void {
        self.flush_failed_pub.store(true, .release);
        if (self.notifier) |n| n.fire();
    }

    /// Start the background flusher. The caller decides what a failure means, so it is returned,
    /// not logged; `Engine.init` refuses to open a store without one.
    pub fn startFlusher(self: *WalWriter) !void {
        self.flusher_thread = try std.Thread.spawn(.{}, flusherLoop, .{self});
    }

    pub fn deinit(self: *WalWriter) void {
        self.shutdown.store(true, .release);
        self.flush_cond.signal(self.io);

        if (self.flusher_thread) |t| t.join();

        self.lock.lockUncancelable(self.io);
        self.swapAndFlush() catch |err| {
            log.err("WAL final flush failed: {}", .{err});
        };
        self.lock.unlock(self.io);

        self.front.deinit(self.allocator);
        self.back.deinit(self.allocator);
        self.allocator.free(self.direct_buf);
        self.file.close(self.io);
    }

    pub fn truncateAfterCheckpoint(self: *WalWriter) !void {
        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);

        // With nothing queued `swapAndFlush` returns before its own check, and the truncate below
        // would raise the watermark over the records the failed flush lost.
        if (self.fsync_failed) return error.WalFlushFailed;
        if (self.retain_floor.load(.acquire) < self.sequence) return error.WalRetainedByReplica;

        try self.swapAndFlush();

        try sys.ftruncate(self.file.handle, 0);
        sys.fdatasync(self.file.handle) catch |err| {
            log.warn("WAL truncate fdatasync failed: {}", .{err});
        };

        if (self.direct_io) {
            sys.fallocate(self.file.handle, PREALLOC_SIZE) catch |err| {
                log.warn("WAL post-truncate fallocate failed: {}", .{err});
            };
        }

        self.last_durable_seq = self.sequence;
        self.pending_max_seq = 0;
        self.write_offset = 0;
        self.durable_offset = 0;
        self.truncation_epoch += 1;
        self.publishDurable();
        self.flush_done_cond.broadcast(self.io);
    }

    pub fn append(self: *WalWriter, op_code: u8, data: []const u8) !u64 {
        // Recovery refuses a record above this bound, so acknowledging one would write a WAL
        // the store cannot boot from. Refuse before a sequence is taken.
        if (data.len > MAX_RECOVERY_DATA_LEN) return error.RecordTooLarge;

        const checksum = std.hash.crc.Crc32.hash(data);

        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);

        while (self.appends_paused) self.append_cond.waitUncancelable(self.io, &self.lock);
        // A failed flush is permanent: no later record may be written after the hole, or a
        // later success would make the lost record look durable.
        if (self.fsync_failed) return error.WalFlushFailed;
        try self.front.ensureUnusedCapacity(self.allocator, HEADER_SIZE + data.len);

        self.sequence += 1;
        const seq = self.sequence;

        const header = WalEntryHeader{
            .sequence = seq,
            .op_code = op_code,
            ._pad = @splat(0),
            .data_len = @intCast(data.len),
            .checksum = checksum,
            ._pad2 = @splat(0),
        };

        const header_bytes: *const [HEADER_SIZE]u8 = @ptrCast(&header);
        self.front.appendSliceAssumeCapacity(header_bytes);
        self.front.appendSliceAssumeCapacity(data);

        self.entry_count += 1;
        self.pending_max_seq = seq;

        if (self.entry_count >= self.batch_size) {
            self.flush_cond.signal(self.io);
        }

        return seq;
    }

    pub fn awaitDurable(self: *WalWriter, seq: u64) !void {
        if (seq == 0) return;
        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);
        while (self.last_durable_seq < seq) {
            if (self.fsync_failed) return error.WalFlushFailed;
            self.flush_cond.signal(self.io);
            self.flush_done_cond.wait(self.io, &self.lock);
        }
    }

    pub fn sync(self: *WalWriter) !void {
        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);
        // Checked here, not in `swapAndFlush`: with nothing queued that returns early, and
        // `deinit` calls it too, where a failure is already known and must not be logged again.
        if (self.fsync_failed) return error.WalFlushFailed;
        try self.swapAndFlush();
    }

    pub fn getSequence(self: *WalWriter) u64 {
        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);
        return self.sequence;
    }

    pub fn durableBoundary(self: *WalWriter) DurableBoundary {
        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);
        return .{
            .sequence = self.last_durable_seq,
            .offset = self.durable_offset,
            .truncation_epoch = self.truncation_epoch,
        };
    }

    pub fn waitDurableBeyond(self: *WalWriter, sequence: u64, timeout_ns: u64) bool {
        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);
        if (self.last_durable_seq > sequence) return true;
        self.flush_done_cond.timedWait(self.io, &self.lock, timeout_ns);
        return self.last_durable_seq > sequence;
    }

    pub fn setRetainFloor(self: *WalWriter, lsn: u64) void {
        self.retain_floor.store(lsn, .release);
    }

    /// Whether the WAL opened with `O_DIRECT` (`true`) or fell back to buffered I/O (`false`)
    /// because the filesystem rejected direct I/O. Lets an observer interpret the durability
    /// cost: buffered `fdatasync` on an overlay/virtiofs mount behaves unlike `O_DIRECT` on a
    /// raw block device.
    pub fn usingDirectIo(self: *const WalWriter) bool {
        return self.direct_io;
    }

    /// The number of `fdatasync` calls the flusher has completed since open. Under group commit
    /// this trails the append count; `appends / fsyncCount()` is the mean batch occupancy, which
    /// distinguishes a parallelism win from a change in `fdatasync` amortization.
    pub fn fsyncCount(self: *const WalWriter) u64 {
        return self.fsync_count.load(.monotonic);
    }

    fn swapAndFlush(self: *WalWriter) !void {
        while (self.back_in_flight) {
            self.flush_done_cond.wait(self.io, &self.lock);
        }

        if (self.front.items.len == 0) return;
        if (self.fsync_failed) return error.WalFlushFailed;

        const flush_seq = self.pending_max_seq;

        const tmp = self.front;
        self.front = self.back;
        self.back = tmp;
        self.entry_count = 0;
        self.pending_max_seq = 0;

        self.flushBack() catch |err| {
            self.fsync_failed = true;
            self.publishFailure();
            self.flush_done_cond.broadcast(self.io);
            return err;
        };

        self.markDurable(flush_seq);
        self.flush_done_cond.broadcast(self.io);
    }

    fn markDurable(self: *WalWriter, flush_seq: u64) void {
        // The watermark covers every sequence below it, so it must never pass a failed batch.
        if (self.fsync_failed) return;
        if (flush_seq > self.last_durable_seq) self.last_durable_seq = flush_seq;
        self.durable_offset = self.write_offset;
        self.publishDurable();
    }

    fn flushBack(self: *WalWriter) !void {
        if (self.back.items.len == 0) return;
        defer self.back.clearRetainingCapacity();

        if (self.direct_io) {
            const n = self.back.items.len;
            const padded = paddedLength(n);

            if (padded > self.direct_buf.len) {
                var new_cap = if (self.direct_buf.len == 0) BLOCK_SIZE else self.direct_buf.len;
                while (new_cap < padded) new_cap *= 2;
                const new_buf = try self.allocator.alignedAlloc(u8, .fromByteUnits(BLOCK_SIZE), new_cap);
                self.allocator.free(self.direct_buf);
                self.direct_buf = new_buf;
            }

            @memcpy(self.direct_buf[0..n], self.back.items);
            @memset(self.direct_buf[n..padded], PAD_BYTE);

            try sys.pwriteAll(self.file.handle, self.direct_buf[0..padded], self.write_offset);
            self.write_offset += padded;
        } else {
            try sys.pwriteAll(self.file.handle, self.back.items, self.write_offset);
            self.write_offset += self.back.items.len;
        }

        try sys.fdatasync(self.file.handle);
        _ = self.fsync_count.fetchAdd(1, .monotonic);
    }

    fn paddedLength(n: usize) usize {
        const aligned = std.mem.alignForward(usize, n, BLOCK_SIZE);
        if (aligned > n and aligned - n < HEADER_SIZE) return aligned + BLOCK_SIZE;
        return aligned;
    }

    fn settleTail(io: Io, scan_file: Io.File, valid_end: u64, direct_io: bool) !u64 {
        try scan_file.setLength(io, valid_end);
        if (!direct_io) return valid_end;

        const settled = paddedLength(@intCast(valid_end));
        if (settled > valid_end) {
            var pad: [2 * BLOCK_SIZE]u8 = undefined;
            @memset(&pad, PAD_BYTE);
            try sys.pwriteAll(scan_file.handle, pad[0..@intCast(settled - valid_end)], valid_end);
            try sys.fsync(scan_file.handle);
        }
        return settled;
    }

    fn flusherLoop(self: *WalWriter) void {
        while (!self.shutdown.load(.acquire)) {
            self.lock.lockUncancelable(self.io);

            // After a failure the flusher writes nothing more: in direct-I/O mode a later batch
            // would overwrite the failed one at the same offset and replay would never see it.
            if (self.fsync_failed) {
                self.lock.unlock(self.io);
                break;
            }

            if (self.entry_count < self.batch_size and !self.shutdown.load(.acquire)) {
                self.flush_cond.timedWait(self.io, &self.lock, 2 * std.time.ns_per_ms);
            }

            if (self.front.items.len == 0) {
                self.lock.unlock(self.io);
                continue;
            }

            const flush_seq = self.pending_max_seq;

            const tmp = self.front;
            self.front = self.back;
            self.back = tmp;
            self.entry_count = 0;
            self.pending_max_seq = 0;
            self.back_in_flight = true;
            self.lock.unlock(self.io);

            const flush_result = self.flushBack();

            self.lock.lockUncancelable(self.io);
            if (flush_result) |_| {
                self.markDurable(flush_seq);
            } else |err| {
                log.err("WAL flusher: flush failed: {}", .{err});
                self.fsync_failed = true;
                self.publishFailure();
            }
            self.back_in_flight = false;
            self.flush_done_cond.broadcast(self.io);
            self.lock.unlock(self.io);
        }

        self.lock.lockUncancelable(self.io);
        if (self.front.items.len > 0 and !self.fsync_failed) {
            const flush_seq = self.pending_max_seq;
            const tmp = self.front;
            self.front = self.back;
            self.back = tmp;
            self.entry_count = 0;
            self.pending_max_seq = 0;
            self.back_in_flight = true;
            self.lock.unlock(self.io);

            const drain_result = self.flushBack();

            self.lock.lockUncancelable(self.io);
            if (drain_result) |_| {
                self.markDurable(flush_seq);
            } else |_| {
                self.fsync_failed = true;
                self.publishFailure();
            }
            self.back_in_flight = false;
            self.flush_done_cond.broadcast(self.io);
        }
        self.lock.unlock(self.io);
    }

    fn openWithDirect(io: Io, path: []const u8) !struct { Io.File, bool } {
        const flags: sys.OpenFlags = .{
            .ACCMODE = .RDWR,
            .CREAT = true,
            .CLOEXEC = true,
            .DIRECT = true,
        };
        const direct_fd = sys.open(path, flags, 0o644) catch |err| {
            log.warn("WAL: O_DIRECT open failed at {s} ({}); using buffered I/O", .{ path, err });
            const fallback = try openOrCreateFile(io, path);
            return .{ fallback, false };
        };
        return .{ Io.File{ .handle = direct_fd, .flags = .{ .nonblocking = false } }, true };
    }

    fn openOrCreateFile(io: Io, path: []const u8) !Io.File {
        return Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write }) catch |err| switch (err) {
            error.FileNotFound => {
                const created = try Io.Dir.cwd().createFile(io, path, .{ .read = true, .truncate = false });
                // The records are fdatasync'd, but the new directory entry is not: without this
                // a power loss after the first acknowledged commit could lose wal.bin itself.
                snapshot.fsyncDir(Io.Dir.path.dirname(path) orelse ".");
                return created;
            },
            else => return err,
        };
    }

    const MAX_RECOVERY_DATA_LEN: u32 = 16 * 1024 * 1024;

    const ScanResult = struct { last_sequence: u64, valid_end: u64 };

    const RecordVerdict = union(enum) {
        valid: struct { sequence: u64, end: u64 },
        padding,
        preallocated,
        invalid,
    };

    /// Whether a record header can belong to a well-formed WAL that already holds `last_seq`:
    /// strictly increasing sequence, zero pads, and a payload within the recovery bound. Shared
    /// by the open-time scan and `wal_replay.WalReader`.
    pub fn headerSane(header: WalEntryHeader, last_seq: u64) bool {
        return header.sequence > last_seq and
            header.data_len <= MAX_RECOVERY_DATA_LEN and
            std.mem.allEqual(u8, &header._pad, 0) and
            std.mem.allEqual(u8, &header._pad2, 0);
    }

    fn scanWal(io: Io, file: Io.File, allocator: std.mem.Allocator, batch_size: u32) !ScanResult {
        const file_size = try file.length(io);
        if (file_size == 0) return .{ .last_sequence = 0, .valid_end = 0 };

        var data_buf: std.ArrayList(u8) = .empty;
        defer data_buf.deinit(allocator);

        var last_seq: u64 = 0;
        var pos: u64 = 0;

        while (pos + HEADER_SIZE <= file_size) {
            switch (try readRecord(file.handle, pos, file_size, last_seq, &data_buf, allocator)) {
                .valid => |record| {
                    last_seq = record.sequence;
                    pos = record.end;
                },
                .preallocated => {
                    // A zeroed header is normally the fallocated tail, but a lost block also
                    // reads as zeros, so apply the same refusal rule as a corrupt record.
                    const trailing = try countValidRecordsAfter(file.handle, pos, file_size, last_seq, &data_buf, allocator, batch_size);
                    if (trailing > batch_size) {
                        log.warn("WAL: zeroed record header at offset {d} is followed by {d} valid records (more than one batch of {d}); refusing to start", .{ pos, trailing, batch_size });
                        return error.WalCorrupt;
                    }
                    if (trailing > 0) {
                        log.warn("WAL: truncating at a zeroed record header at offset {d}: {d} trailing records discarded", .{ pos, trailing });
                    }
                    break;
                },
                .padding => {
                    const next_block = std.mem.alignForward(u64, pos + 1, BLOCK_SIZE);
                    if (next_block >= file_size) break;
                    pos = next_block;
                },
                .invalid => {
                    const trailing = try countValidRecordsAfter(file.handle, pos, file_size, last_seq, &data_buf, allocator, batch_size);
                    if (trailing > batch_size) {
                        log.warn("WAL: corrupt record at offset {d} is followed by {d} valid records (more than one batch of {d}); refusing to start", .{ pos, trailing, batch_size });
                        return error.WalCorrupt;
                    }
                    log.warn("WAL: truncating torn tail at offset {d}: {d} bytes, {d} trailing records discarded", .{ pos, file_size - pos, trailing });
                    break;
                },
            }
        }

        return .{ .last_sequence = last_seq, .valid_end = pos };
    }

    fn readRecord(fd: sys.fd_t, pos: u64, file_size: u64, last_seq: u64, data_buf: *std.ArrayList(u8), allocator: std.mem.Allocator) !RecordVerdict {
        var header_buf: [HEADER_SIZE]u8 = undefined;
        const hn = try sys.preadAll(fd, &header_buf, pos);
        if (hn < HEADER_SIZE) return .invalid;
        if (std.mem.allEqual(u8, &header_buf, 0)) return .preallocated;
        if (std.mem.allEqual(u8, &header_buf, PAD_BYTE)) return .padding;

        const header = std.mem.bytesToValue(WalEntryHeader, &header_buf);
        if (!headerSane(header, last_seq)) return .invalid;

        const end = pos + HEADER_SIZE + header.data_len;
        if (end > file_size) return .invalid;

        try data_buf.resize(allocator, header.data_len);
        const dn = try sys.preadAll(fd, data_buf.items, pos + HEADER_SIZE);
        if (dn < header.data_len) return .invalid;
        if (std.hash.crc.Crc32.hash(data_buf.items) != header.checksum) return .invalid;

        return .{ .valid = .{ .sequence = header.sequence, .end = end } };
    }

    fn countValidRecordsAfter(fd: sys.fd_t, bad_pos: u64, file_size: u64, last_seq: u64, data_buf: *std.ArrayList(u8), allocator: std.mem.Allocator, limit: u32) !u32 {
        var count: u32 = 0;
        var seq = last_seq;
        var pos = std.mem.alignForward(u64, bad_pos + 1, BLOCK_SIZE);

        // Zero blocks are skipped too, not taken as the end: a lost run of blocks reads as zeros
        // just like the fallocated tail. Probing to the end of the file is one header read per
        // block, about 16k reads for the 64 MiB preallocation.
        while (pos + HEADER_SIZE <= file_size and count <= limit) {
            switch (try readRecord(fd, pos, file_size, seq, data_buf, allocator)) {
                .valid => |record| {
                    count += 1;
                    seq = record.sequence;
                    pos = record.end;
                },
                .preallocated, .padding, .invalid => pos = std.mem.alignForward(u64, pos + 1, BLOCK_SIZE),
            }
        }

        return count;
    }
};

fn initHeap(allocator: std.mem.Allocator, dir: []const u8, batch_size: u32, base_sequence: u64) !*WalWriter {
    const w = try allocator.create(WalWriter);
    w.* = try WalWriter.init(std.testing.io, allocator, dir, batch_size, base_sequence, true);
    try w.startFlusher();
    return w;
}

fn deinitHeap(w: *WalWriter) void {
    const allocator = w.allocator;
    w.deinit();
    allocator.destroy(w);
}

fn resetTestDir(tmp_dir: []const u8) void {
    Io.Dir.cwd().deleteTree(std.testing.io, tmp_dir) catch {};
    Io.Dir.createDirAbsolute(std.testing.io, tmp_dir, .default_dir) catch {};
}

fn removeTestDir(tmp_dir: []const u8) void {
    Io.Dir.cwd().deleteTree(std.testing.io, tmp_dir) catch {};
}

fn sleepMs(ms: i64) void {
    std.testing.io.sleep(.fromMilliseconds(ms), .awake) catch {};
}

test "append entries and verify sequence" {
    const tmp_dir = "/tmp/wal_test_append";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
    defer deinitHeap(writer);

    const seq1 = try writer.append(test_op, "cat1");
    const seq2 = try writer.append(test_op, "link1");
    const seq3 = try writer.append(test_op, "cat1-updated");

    try std.testing.expectEqual(@as(u64, 1), seq1);
    try std.testing.expectEqual(@as(u64, 2), seq2);
    try std.testing.expectEqual(@as(u64, 3), seq3);
    try std.testing.expectEqual(@as(u64, 3), writer.getSequence());
}

test "sync flushes to disk" {
    const tmp_dir = "/tmp/wal_test_sync";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
        defer deinitHeap(writer);

        _ = try writer.append(test_op, "data1");
        _ = try writer.append(test_op, "data2");
        try writer.sync();
    }

    {
        const writer2 = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
        defer deinitHeap(writer2);

        try std.testing.expectEqual(@as(u64, 2), writer2.getSequence());

        const seq3 = try writer2.append(test_op, "data3");
        try std.testing.expectEqual(@as(u64, 3), seq3);
    }
}

test "durability notifier fires on flush and the published watermark tracks last_durable_seq" {
    const tmp_dir = "/tmp/wal_test_notifier";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    const Sink = struct {
        fires: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
        fn onNotify(ctx: *anyopaque) void {
            const s: *@This() = @ptrCast(@alignCast(ctx));
            _ = s.fires.fetchAdd(1, .monotonic);
        }
    };
    var sink = Sink{};

    const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
    defer deinitHeap(writer);
    writer.setNotifier(.{ .ctx = &sink, .notify_fn = Sink.onNotify });

    try std.testing.expectEqual(@as(u64, 0), writer.durableSeqPublished());
    _ = try writer.append(test_op, "a");
    _ = try writer.append(test_op, "b");
    try writer.sync();

    try std.testing.expectEqual(@as(u64, 2), writer.durableSeqPublished());
    try std.testing.expect(sink.fires.load(.monotonic) >= 1);
    try std.testing.expect(!writer.flushFailedPublished());
}

test "batch auto-flush on reaching batch_size" {
    const tmp_dir = "/tmp/wal_test_batch";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    const writer = try initHeap(std.testing.allocator, tmp_dir, 3, 0);
    defer deinitHeap(writer);

    _ = try writer.append(test_op, "a");
    _ = try writer.append(test_op, "b");
    {
        writer.lock.lockUncancelable(std.testing.io);
        const has_data = writer.front.items.len > 0;
        writer.lock.unlock(std.testing.io);
        try std.testing.expect(has_data);
    }

    _ = try writer.append(test_op, "c");

    sleepMs(20);

    {
        writer.lock.lockUncancelable(std.testing.io);
        const front_empty = writer.front.items.len == 0;
        const count_zero = writer.entry_count == 0;
        writer.lock.unlock(std.testing.io);
        try std.testing.expect(front_empty);
        try std.testing.expect(count_zero);
    }
}

test "async WAL: concurrent writers" {
    const tmp_dir = "/tmp/wal_test_concurrent";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    const writer = try initHeap(std.testing.allocator, tmp_dir, 16, 0);
    defer deinitHeap(writer);

    const Writer = struct {
        fn run(w: *WalWriter) void {
            var i: usize = 0;
            while (i < 500) : (i += 1) {
                _ = w.append(test_op, "concurrent-data") catch {};
            }
        }
    };

    const N = 4;
    var threads: [N]std.Thread = undefined;
    for (&threads) |*t| {
        t.* = try std.Thread.spawn(.{}, Writer.run, .{writer});
    }
    for (&threads) |t| t.join();

    try writer.sync();

    try std.testing.expectEqual(@as(u64, 2000), writer.getSequence());
}

test "async WAL: deinit flushes all pending entries" {
    const tmp_dir = "/tmp/wal_test_deinit";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        const writer = try initHeap(std.testing.allocator, tmp_dir, 1000, 0);
        var i: u32 = 0;
        while (i < 50) : (i += 1) {
            _ = try writer.append(test_op, "pending-data");
        }
        deinitHeap(writer);
    }

    {
        const writer2 = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
        defer deinitHeap(writer2);
        try std.testing.expectEqual(@as(u64, 50), writer2.getSequence());
    }
}

test "truncateAfterCheckpoint zeroes the WAL and preserves the sequence" {
    const tmp_dir = "/tmp/wal_test_truncate_checkpoint";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
        defer deinitHeap(writer);

        _ = try writer.append(test_op, "cat-a");
        _ = try writer.append(test_op, "link-a");
        _ = try writer.append(test_op, "cat-a-v2");
        try std.testing.expectEqual(@as(u64, 3), writer.getSequence());

        try writer.truncateAfterCheckpoint();

        try std.testing.expectEqual(@as(u64, 3), writer.getSequence());

        const path = try Io.Dir.path.join(std.testing.allocator, &.{ tmp_dir, "wal.bin" });
        defer std.testing.allocator.free(path);
        const scan_file = try Io.Dir.cwd().openFile(std.testing.io, path, .{ .mode = .read_write });
        defer scan_file.close(std.testing.io);
        const recovered = try WalWriter.scanWal(std.testing.io, scan_file, std.testing.allocator, 32);
        try std.testing.expectEqual(@as(u64, 0), recovered.last_sequence);

        const seq = try writer.append(test_op, "post-truncate");
        try std.testing.expectEqual(@as(u64, 4), seq);
    }

    {
        const writer2 = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
        defer deinitHeap(writer2);
        try std.testing.expectEqual(@as(u64, 4), writer2.getSequence());
    }
}

test "init resumes the sequence from base_sequence over an empty WAL" {
    const tmp_dir = "/tmp/wal_test_base_sequence";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 17);
    defer deinitHeap(writer);

    try std.testing.expectEqual(@as(u64, 17), writer.getSequence());
    const seq = try writer.append(test_op, "resumed");
    try std.testing.expectEqual(@as(u64, 18), seq);
}

test "retain floor blocks truncation until replicas ack the full WAL" {
    const tmp_dir = "/tmp/wal_test_retain_floor";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
    defer deinitHeap(writer);

    _ = try writer.append(test_op, "a");
    _ = try writer.append(test_op, "b");
    _ = try writer.append(test_op, "c");

    writer.setRetainFloor(2);
    try std.testing.expectError(error.WalRetainedByReplica, writer.truncateAfterCheckpoint());

    writer.setRetainFloor(3);
    try writer.truncateAfterCheckpoint();
    try std.testing.expectEqual(@as(u64, 3), writer.getSequence());
}

test "post-truncate appends carry monotonic sequences and survive reopen" {
    const tmp_dir = "/tmp/wal_test_post_truncate_monotonic";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    var final_seq: u64 = 0;
    {
        const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
        defer deinitHeap(writer);

        _ = try writer.append(test_op, "pre-1");
        _ = try writer.append(test_op, "pre-2");
        try writer.truncateAfterCheckpoint();

        try std.testing.expectEqual(@as(u64, 3), try writer.append(test_op, "post-1"));
        try std.testing.expectEqual(@as(u64, 4), try writer.append(test_op, "post-2"));
        try writer.sync();
        final_seq = writer.getSequence();
    }

    {
        const writer2 = try initHeap(std.testing.allocator, tmp_dir, 32, final_seq);
        defer deinitHeap(writer2);
        try std.testing.expectEqual(final_seq, writer2.getSequence());
        try std.testing.expectEqual(final_seq + 1, try writer2.append(test_op, "post-reopen"));
    }
}

test "direct-io: restart after appends does not orphan later entries" {
    const wal_replay = @import("wal_replay.zig");

    const tmp_dir = "/tmp/wal_test_restart_no_orphan";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
        _ = try writer.append(test_op, "session1-a");
        _ = try writer.append(test_op, "session1-b");
        deinitHeap(writer);
    }

    {
        const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
        _ = try writer.append(test_op, "session2-c");
        deinitHeap(writer);
    }

    {
        const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
        defer deinitHeap(writer);
        try std.testing.expectEqual(@as(u64, 3), writer.getSequence());
    }

    const reader_opt = try wal_replay.WalReader.init(std.testing.io, tmp_dir);
    var reader = reader_opt.?;
    defer reader.close();
    var count: u64 = 0;
    while (try reader.next()) |entry| {
        count += 1;
        try std.testing.expectEqual(count, entry.sequence);
    }
    try std.testing.expectEqual(@as(u64, 3), count);
}

const StressStats = struct {
    total_appends: std.atomic.Value(u64) = .{ .raw = 0 },
    total_truncates: std.atomic.Value(u64) = .{ .raw = 0 },
    total_syncs: std.atomic.Value(u64) = .{ .raw = 0 },
};

const StressCtx = struct {
    writer: *WalWriter,
    stats: *StressStats,
    should_stop: *std.atomic.Value(bool),
};

fn stressAppenderRun(ctx: StressCtx) void {
    var payload: [8]u8 = undefined;
    while (!ctx.should_stop.load(.acquire)) {
        const seq = ctx.writer.append(test_op, &payload) catch {
            return;
        };
        _ = seq;
        _ = ctx.stats.total_appends.fetchAdd(1, .monotonic);
    }
}

fn stressTruncateRun(ctx: StressCtx) void {
    var prng = std.Random.DefaultPrng.init(0xABCDEF01);
    while (!ctx.should_stop.load(.acquire)) {
        const jitter_ms = prng.random().intRangeAtMost(i64, 30, 80);
        sleepMs(jitter_ms);

        if (ctx.should_stop.load(.acquire)) break;
        ctx.writer.truncateAfterCheckpoint() catch return;
        _ = ctx.stats.total_truncates.fetchAdd(1, .monotonic);
    }
}

fn stressSyncRun(ctx: StressCtx) void {
    var prng = std.Random.DefaultPrng.init(0x13579BDF);
    while (!ctx.should_stop.load(.acquire)) {
        const jitter_ms = prng.random().intRangeAtMost(i64, 5, 25);
        sleepMs(jitter_ms);

        if (ctx.should_stop.load(.acquire)) break;
        ctx.writer.sync() catch return;
        _ = ctx.stats.total_syncs.fetchAdd(1, .monotonic);
    }
}

test "stress: concurrent append + sync + truncate, then recovery contract" {
    const wal_replay = @import("wal_replay.zig");

    const tmp_dir = "/tmp/wal_stress_v2";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    const writer = try initHeap(std.testing.allocator, tmp_dir, 64, 0);
    defer deinitHeap(writer);

    var stats = StressStats{};
    var should_stop = std.atomic.Value(bool).init(false);

    const ctx = StressCtx{
        .writer = writer,
        .stats = &stats,
        .should_stop = &should_stop,
    };

    const N_APPENDERS = 4;
    var appender_threads: [N_APPENDERS]std.Thread = undefined;
    for (&appender_threads) |*t| {
        t.* = try std.Thread.spawn(.{}, stressAppenderRun, .{ctx});
    }
    const truncate_thread = try std.Thread.spawn(.{}, stressTruncateRun, .{ctx});
    const sync_thread = try std.Thread.spawn(.{}, stressSyncRun, .{ctx});

    sleepMs(1500);
    should_stop.store(true, .release);

    for (&appender_threads) |*t| t.join();
    truncate_thread.join();
    sync_thread.join();

    try writer.sync();
    const final_seq = writer.getSequence();

    {
        var reader_opt = try wal_replay.WalReader.init(std.testing.io, tmp_dir);
        if (reader_opt) |*reader| {
            defer reader.close();
            var last_seen: u64 = 0;
            while (try reader.next()) |entry| {
                if (last_seen != 0) {
                    try std.testing.expectEqual(last_seen + 1, entry.sequence);
                }
                try std.testing.expectEqual(@as(usize, 8), entry.data.len);
                last_seen = entry.sequence;
            }
            if (last_seen != 0) {
                try std.testing.expectEqual(final_seq, last_seen);
            }
        } else {
            try std.testing.expectEqual(@as(u64, 0), final_seq);
        }
    }

    {
        const writer2 = try initHeap(std.testing.allocator, tmp_dir, 64, final_seq);
        defer deinitHeap(writer2);
        try std.testing.expectEqual(final_seq, writer2.getSequence());
        const next_payload: [8]u8 = @splat(0);
        const new_seq = try writer2.append(test_op, &next_payload);
        try std.testing.expectEqual(final_seq + 1, new_seq);
        try writer2.sync();
    }

    try std.testing.expect(stats.total_appends.load(.acquire) > 100);
    try std.testing.expect(stats.total_truncates.load(.acquire) >= 3);
    try std.testing.expect(stats.total_syncs.load(.acquire) >= 3);
}

test "init propagates a scan failure instead of truncating the WAL" {
    const tmp_dir = "/tmp/wal_test_scan_failure";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
        _ = try writer.append(test_op, "keep-1");
        _ = try writer.append(test_op, "keep-2");
        _ = try writer.append(test_op, "keep-3");
        deinitHeap(writer);
    }

    var saw_failure = false;
    var fail_index: usize = 0;
    while (fail_index < 16) : (fail_index += 1) {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_index });
        var writer = WalWriter.init(std.testing.io, failing.allocator(), tmp_dir, 32, 0, true) catch {
            saw_failure = true;
            continue;
        };
        writer.deinit();
        break;
    }
    try std.testing.expect(saw_failure);

    {
        const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
        defer deinitHeap(writer);
        try std.testing.expectEqual(@as(u64, 3), writer.getSequence());
    }
}

test "append blocks while appends are paused and completes after resume" {
    const tmp_dir = "/tmp/wal_test_pause_appends";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    const writer = try initHeap(std.testing.allocator, tmp_dir, 32, 0);
    defer deinitHeap(writer);

    const Appender = struct {
        done: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
        seq: u64 = 0,

        fn run(self: *@This(), w: *WalWriter) void {
            self.seq = w.append(test_op, "paused") catch 0;
            self.done.store(true, .release);
        }
    };

    writer.pauseAppends();
    var appender = Appender{};
    const thread = try std.Thread.spawn(.{}, Appender.run, .{ &appender, writer });

    sleepMs(30);
    try std.testing.expect(!appender.done.load(.acquire));
    try std.testing.expectEqual(@as(u64, 0), writer.getSequence());

    writer.resumeAppends();
    thread.join();
    try std.testing.expect(appender.done.load(.acquire));
    try std.testing.expectEqual(@as(u64, 1), appender.seq);
}

fn writeRawRecord(file: Io.File, offset: u64, sequence: u64, data: []const u8, checksum: u32) !u64 {
    const header = WalEntryHeader{
        .sequence = sequence,
        .op_code = test_op,
        .data_len = @intCast(data.len),
        .checksum = checksum,
    };
    try file.writePositionalAll(std.testing.io, std.mem.asBytes(&header), offset);
    try file.writePositionalAll(std.testing.io, data, offset + HEADER_SIZE);
    return offset + HEADER_SIZE + data.len;
}

fn writeValidRecord(file: Io.File, offset: u64, sequence: u64, data: []const u8) !u64 {
    return writeRawRecord(file, offset, sequence, data, std.hash.crc.Crc32.hash(data));
}

test "a torn tail of at most one batch is trimmed on open" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(dir);

    var valid_end: u64 = 0;
    {
        const file = try tmp.dir.createFile(std.testing.io, "wal.bin", .{ .read = true });
        defer file.close(std.testing.io);
        var offset: u64 = 0;
        offset = try writeValidRecord(file, offset, 1, "one");
        offset = try writeValidRecord(file, offset, 2, "two");
        offset = try writeValidRecord(file, offset, 3, "three");
        valid_end = offset;
        _ = try writeRawRecord(file, offset, 4, "torn", 0xDEADBEEF);
        var later: u64 = BLOCK_SIZE;
        later = try writeValidRecord(file, later, 5, "five");
        _ = try writeValidRecord(file, later, 6, "six");
    }

    var writer = try WalWriter.init(std.testing.io, std.testing.allocator, dir, 4, 0, false);
    defer writer.deinit();

    try std.testing.expectEqual(@as(u64, 3), writer.getSequence());
    const trimmed = try tmp.dir.openFile(std.testing.io, "wal.bin", .{});
    defer trimmed.close(std.testing.io);
    try std.testing.expectEqual(valid_end, try trimmed.length(std.testing.io));
}

test "valid records more than a batch beyond a corrupt record refuse recovery with WalCorrupt" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(dir);

    {
        const file = try tmp.dir.createFile(std.testing.io, "wal.bin", .{ .read = true });
        defer file.close(std.testing.io);
        _ = try writeRawRecord(file, 0, 1, "corrupt", 0xDEADBEEF);
        var offset: u64 = BLOCK_SIZE;
        var sequence: u64 = 2;
        while (sequence <= 7) : (sequence += 1) offset = try writeValidRecord(file, offset, sequence, "later");
    }

    try std.testing.expectError(error.WalCorrupt, WalWriter.init(std.testing.io, std.testing.allocator, dir, 4, 0, false));
}

// Swap `fd` for a read-only `/dev/null` so the next write through it fails with EBADF, the way
// a storage fault would; `restoreFd` puts the real file back.
fn breakFd(fd: sys.fd_t) sys.fd_t {
    const linux = std.os.linux;
    const saved: sys.fd_t = @intCast(linux.dup(fd));
    const read_only: sys.fd_t = @intCast(linux.open("/dev/null", .{ .ACCMODE = .RDONLY }, 0));
    _ = linux.dup2(read_only, fd);
    _ = linux.close(read_only);
    return saved;
}

fn restoreFd(fd: sys.fd_t, saved: sys.fd_t) void {
    const linux = std.os.linux;
    _ = linux.dup2(saved, fd);
    _ = linux.close(saved);
}

/// Test aid for a durability wait that a missing failed-flush guard would leave blocked for
/// good. It stands in for a flusher: it waits on `flush_cond`, which in these tests only a
/// blocked waiter signals, and answers by marking `seq` durable. With the guard the waiter
/// returns `WalFlushFailed` without signalling and `finish` sends the aid home unanswered;
/// without it the waiter is woken into a success the test rejects, so the test fails at once
/// instead of hanging, and no clock decides either outcome.
pub const WaiterRelease = struct {
    writer: *WalWriter,
    seq: u64,
    ready: bool = false,
    finished: bool = false,
    ready_cond: Io.Condition = .init,
    thread: ?std.Thread = null,

    /// Returns once the aid is registered on `flush_cond`, so the waiter's signal cannot be lost.
    pub fn start(self: *WaiterRelease) !void {
        self.thread = try std.Thread.spawn(.{}, run, .{self});
        self.writer.lock.lockUncancelable(self.writer.io);
        defer self.writer.lock.unlock(self.writer.io);
        while (!self.ready) self.ready_cond.waitUncancelable(self.writer.io, &self.writer.lock);
    }

    pub fn finish(self: *WaiterRelease) void {
        {
            self.writer.lock.lockUncancelable(self.writer.io);
            defer self.writer.lock.unlock(self.writer.io);
            self.finished = true;
            self.writer.flush_cond.signal(self.writer.io);
        }
        self.thread.?.join();
    }

    fn run(self: *WaiterRelease) void {
        const writer = self.writer;
        writer.lock.lockUncancelable(writer.io);
        defer writer.lock.unlock(writer.io);
        self.ready = true;
        self.ready_cond.signal(writer.io);
        // `TimedCondition.wait` can return spuriously, so wait for the epoch to move: a signal
        // from the waiter or from `finish`, each sent under the lock this check holds.
        const seen = writer.flush_cond.epoch.load(.acquire);
        while (writer.flush_cond.epoch.load(.acquire) == seen) writer.flush_cond.wait(writer.io, &writer.lock);
        if (self.finished) return;
        writer.last_durable_seq = self.seq;
        writer.publishDurable();
        writer.flush_done_cond.broadcast(writer.io);
    }
};

/// Expects `awaitDurable(seq)` to refuse a sequence a failed flush lost, failing rather than
/// hanging if the refusal is missing (see `WaiterRelease`).
fn expectAwaitRefused(writer: *WalWriter, seq: u64) !void {
    var release = WaiterRelease{ .writer = writer, .seq = seq };
    try release.start();
    const waited = writer.awaitDurable(seq);
    release.finish();
    try std.testing.expectError(error.WalFlushFailed, waited);
}

test "a failed flush stays failed: a later batch never makes the lost sequence durable" {
    // Goal: once a batch fails, no later write may raise the durable watermark past it.
    // Method: fail the sync of batch A by breaking the fd, restore the fd, try to write batch B,
    // then wait for A's last sequence and check the published watermark, for both I/O modes.
    for ([_]bool{ true, false }) |direct| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
        defer std.testing.allocator.free(dir);

        var writer = try WalWriter.init(std.testing.io, std.testing.allocator, dir, 1000, 0, direct);
        defer writer.deinit();

        _ = try writer.append(test_op, "batch-a-1");
        const lost = try writer.append(test_op, "batch-a-2");
        const saved = breakFd(writer.file.handle);
        const failed = writer.sync();
        restoreFd(writer.file.handle, saved);
        try std.testing.expectError(error.BadFileDescriptor, failed);

        _ = writer.append(test_op, "batch-b-3") catch {};
        writer.sync() catch {};

        try expectAwaitRefused(&writer, lost);
        try std.testing.expectEqual(@as(u64, 0), writer.durableSeqPublished());
        try std.testing.expect(writer.flushFailedPublished());
    }
}

fn writeOffsetLocked(writer: *WalWriter) u64 {
    writer.lock.lockUncancelable(writer.io);
    defer writer.lock.unlock(writer.io);
    return writer.write_offset;
}

/// Counts flush attempts the flusher makes after a failure. On a broken descriptor every attempt
/// fails and fires the notifier; stopping the flusher there ends a loop that ignored the failure
/// instead of leaving it to spin.
const FlushAttemptProbe = struct {
    writer: *WalWriter,
    attempts: u32 = 0,

    fn fire(ctx: *anyopaque) void {
        const probe: *FlushAttemptProbe = @ptrCast(@alignCast(ctx));
        probe.attempts += 1;
        probe.writer.shutdown.store(true, .release);
    }
};

test "append refuses a record once a flush has failed" {
    // Goal: no record may take a sequence after a failed flush, or a later successful batch could
    // write it after the hole. Method: mark the flush failed, append, and check the error and
    // that neither the sequence nor the queued bytes moved.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(dir);

    var writer = try WalWriter.init(std.testing.io, std.testing.allocator, dir, 1000, 0, false);
    defer writer.deinit();
    writer.lock.lockUncancelable(writer.io);
    writer.fsync_failed = true;
    writer.lock.unlock(writer.io);

    try std.testing.expectError(error.WalFlushFailed, writer.append(test_op, "after-the-hole"));
    try std.testing.expectEqual(@as(u64, 0), writer.getSequence());
    try std.testing.expectEqual(@as(usize, 0), writer.front.items.len);
}

test "records queued behind a failed batch are never written or acknowledged" {
    // Goal: records appended while a failing batch was in flight sit in `front` after the
    // failure; no path (sync, swapAndFlush, the flusher loop and its final drain, markDurable) may
    // write them after the hole or raise the watermark over them. Method: queue two records,
    // mark the flush failed as the in-flight batch's failure would, then drive each path and
    // check the write offset and the published watermark, for both I/O modes.
    for ([_]bool{ true, false }) |direct| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
        defer std.testing.allocator.free(dir);

        var writer = try WalWriter.init(std.testing.io, std.testing.allocator, dir, 1000, 0, direct);
        defer writer.deinit();
        const offset_start = writeOffsetLocked(&writer);

        _ = try writer.append(test_op, "queued-1");
        const queued = try writer.append(test_op, "queued-2");
        writer.lock.lockUncancelable(writer.io);
        writer.fsync_failed = true;
        writer.lock.unlock(writer.io);

        try std.testing.expectError(error.WalFlushFailed, writer.sync());
        try std.testing.expectEqual(offset_start, writeOffsetLocked(&writer));

        // `sync` refuses before it reaches `swapAndFlush`, whose own check now guards only the
        // final flush in `deinit`. That path logs the refusal as an error, so it is driven here
        // directly instead.
        {
            writer.lock.lockUncancelable(writer.io);
            defer writer.lock.unlock(writer.io);
            try std.testing.expectError(error.WalFlushFailed, writer.swapAndFlush());
        }
        try std.testing.expectEqual(offset_start, writeOffsetLocked(&writer));

        // The flusher runs on this thread with the descriptor broken. With its guards it returns
        // at once without a flush attempt; without them each attempt fails, fires the probe, and
        // the probe stops the loop, so the outcome never depends on how long the test waits.
        var probe = FlushAttemptProbe{ .writer = &writer };
        writer.notifier = .{ .ctx = &probe, .notify_fn = FlushAttemptProbe.fire };
        const saved = breakFd(writer.file.handle);
        writer.flusherLoop();
        restoreFd(writer.file.handle, saved);
        writer.notifier = null;
        try std.testing.expectEqual(@as(u32, 0), probe.attempts);
        try std.testing.expectEqual(offset_start, writeOffsetLocked(&writer));

        writer.lock.lockUncancelable(writer.io);
        writer.markDurable(queued);
        writer.lock.unlock(writer.io);
        try std.testing.expectEqual(@as(u64, 0), writer.durableSeqPublished());
        try expectAwaitRefused(&writer, queued);

        // The queued records are dropped by hand: `deinit`'s final flush would refuse them
        // through the same guard `sync` just proved, and log that refusal as an error.
        writer.lock.lockUncancelable(writer.io);
        writer.front.clearRetainingCapacity();
        writer.lock.unlock(writer.io);
    }
}

test "a zeroed record header followed by more than a batch of valid records refuses recovery" {
    // Goal: a lost run of blocks that reads as zeros must not silently truncate acknowledged
    // records written after it, however many blocks it spans. Method: zero the first header,
    // leave one or three blocks of zeros, put six valid records after them, and open with a
    // batch size of four.
    for ([_]u64{ 1, 3 }) |gap_blocks| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
        defer std.testing.allocator.free(dir);

        {
            const file = try tmp.dir.createFile(std.testing.io, "wal.bin", .{ .read = true });
            defer file.close(std.testing.io);
            const zeros: [BLOCK_SIZE]u8 = @splat(0);
            var block: u64 = 0;
            while (block < gap_blocks) : (block += 1) try file.writePositionalAll(std.testing.io, &zeros, block * BLOCK_SIZE);
            var offset: u64 = gap_blocks * BLOCK_SIZE;
            var sequence: u64 = 1;
            while (sequence <= 6) : (sequence += 1) offset = try writeValidRecord(file, offset, sequence, "acked");
        }

        try std.testing.expectError(error.WalCorrupt, WalWriter.init(std.testing.io, std.testing.allocator, dir, 4, 0, false));
    }
}

test "append refuses a record larger than recovery accepts, before taking a sequence" {
    // Goal: append must never acknowledge a record that the open-time scan would call corrupt.
    // Method: append one byte over the recovery bound, then a normal record, and check the
    // oversized one failed without consuming a sequence.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(dir);

    const oversized = try std.testing.allocator.alloc(u8, WalWriter.MAX_RECOVERY_DATA_LEN + 1);
    defer std.testing.allocator.free(oversized);
    @memset(oversized, 'b');

    var writer = try WalWriter.init(std.testing.io, std.testing.allocator, dir, 4, 0, false);
    defer writer.deinit();
    try std.testing.expectError(error.RecordTooLarge, writer.append(test_op, oversized));
    try std.testing.expectEqual(@as(u64, 1), try writer.append(test_op, "after"));
}

test "init returns an error when no descriptor is left for the direct-I/O reopen" {
    // Goal: running out of file descriptors while opening the WAL is an operating error, so it
    // must come back as an error, not reach unreachable. Method: cap RLIMIT_NOFILE so the scan
    // descriptor is the last one available, then open the WAL with direct I/O.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(dir);

    const linux = std.os.linux;
    const probe: sys.fd_t = @intCast(linux.open("/dev/null", .{ .ACCMODE = .RDONLY }, 0));
    _ = linux.close(probe);
    const limits = try std.posix.getrlimit(.NOFILE);
    try std.posix.setrlimit(.NOFILE, .{ .cur = @intCast(probe + 1), .max = limits.max });
    const result = WalWriter.init(std.testing.io, std.testing.allocator, dir, 32, 0, true);
    std.posix.setrlimit(.NOFILE, limits) catch {};

    if (result) |opened| {
        var writer = opened;
        writer.deinit();
        return error.TestUnexpectedResult;
    } else |err| {
        try std.testing.expectEqual(error.ProcessFdQuotaExceeded, err);
    }
}

test "after a failed flush with nothing queued, sync and truncateAfterCheckpoint refuse and the watermark stays" {
    // Goal: a failed flush stays failed for every caller that could otherwise report the lost
    // records durable. Method: lose one record to a failed sync, restore the descriptor, then
    // call sync and truncateAfterCheckpoint with an empty queue and check the error, the
    // published watermark and that the lost sequence still fails to await.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(dir);

    var writer = try WalWriter.init(std.testing.io, std.testing.allocator, dir, 1000, 0, false);
    defer writer.deinit();

    const lost = try writer.append(test_op, "lost");
    const saved = breakFd(writer.file.handle);
    const failed = writer.sync();
    restoreFd(writer.file.handle, saved);
    try std.testing.expectError(error.BadFileDescriptor, failed);

    try std.testing.expectError(error.WalFlushFailed, writer.sync());
    try std.testing.expectError(error.WalFlushFailed, writer.truncateAfterCheckpoint());
    try std.testing.expectEqual(@as(u64, 0), writer.durableSeqPublished());
    try expectAwaitRefused(&writer, lost);
}
