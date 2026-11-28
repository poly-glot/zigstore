const std = @import("std");
const Io = std.Io;
const wal = @import("wal.zig");

const log = std.log.scoped(.wal_replay);

const MAX_REPLAY_DATA_LEN: usize = 16 * 1024 * 1024;

const BLOCK_SIZE: usize = 4096;

const test_op: u8 = 100;

pub const ReplayEntry = struct {
    sequence: u64,
    op_code: u8,
    data: []const u8,
};

pub const WalReader = struct {
    io: Io,
    file: Io.File,
    buf: []u8,
    buf_len: usize = 0,
    pos: usize = 0,
    file_pos: u64 = 0,
    read_pos: u64 = 0,
    last_sequence: u64 = 0,

    const INITIAL_BUF_LEN: usize = 65536;
    const MAX_BUF_LEN: usize = MAX_REPLAY_DATA_LEN + wal.HEADER_SIZE;

    pub fn init(io: Io, dir: []const u8) !?WalReader {
        const path = try Io.Dir.path.join(std.heap.page_allocator, &.{ dir, "wal.bin" });
        defer std.heap.page_allocator.free(path);

        const file = Io.Dir.cwd().openFile(io, path, .{ .mode = .read_only }) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        errdefer file.close(io);

        const buf = try std.heap.page_allocator.alloc(u8, INITIAL_BUF_LEN);
        return WalReader{
            .io = io,
            .file = file,
            .buf = buf,
        };
    }

    pub fn next(self: *WalReader) !?ReplayEntry {
        const header_size = wal.HEADER_SIZE;

        while (true) {
            try self.ensureBuffered(header_size);
            if (self.available() < header_size) return null;

            var header_aligned: wal.WalEntryHeader align(@alignOf(wal.WalEntryHeader)) = undefined;
            const dst: *[header_size]u8 = @ptrCast(&header_aligned);
            @memcpy(dst, self.buf[self.pos..][0..header_size]);

            if (header_aligned.sequence == 0) return null;

            if (header_aligned.data_len > MAX_REPLAY_DATA_LEN) {
                if (!try self.skipToNextBlock()) return null;
                continue;
            }

            if (!wal.WalWriter.headerSane(header_aligned, self.last_sequence)) return null;

            const data_len: usize = header_aligned.data_len;
            const total_entry_size = header_size + data_len;

            try self.ensureBuffered(total_entry_size);
            if (self.available() < total_entry_size) return null;

            const data = self.buf[self.pos + header_size ..][0..data_len];

            const computed_crc = std.hash.crc.Crc32.hash(data);
            if (computed_crc != header_aligned.checksum) {
                return null;
            }

            const entry = ReplayEntry{
                .sequence = header_aligned.sequence,
                .op_code = header_aligned.op_code,
                .data = data,
            };

            self.pos += total_entry_size;
            self.file_pos += total_entry_size;
            self.last_sequence = entry.sequence;

            return entry;
        }
    }

    fn skipToNextBlock(self: *WalReader) !bool {
        const next_block: u64 = std.mem.alignForward(u64, self.file_pos + 1, BLOCK_SIZE);

        const end_pos: u64 = self.file.length(self.io) catch return false;
        if (next_block >= end_pos) return false;

        self.read_pos = next_block;
        self.buf_len = 0;
        self.pos = 0;
        self.file_pos = next_block;
        return true;
    }

    pub fn close(self: *WalReader) void {
        std.heap.page_allocator.free(self.buf);
        self.file.close(self.io);
    }

    fn available(self: *const WalReader) usize {
        return self.buf_len - self.pos;
    }

    fn ensureBuffered(self: *WalReader, needed: usize) !void {
        if (self.available() >= needed) return;

        if (needed > self.buf.len) {
            const want = @min(@max(needed, self.buf.len *| 2), MAX_BUF_LEN);
            if (want >= needed) {
                self.buf = try std.heap.page_allocator.realloc(self.buf, want);
            }
        }

        const remaining = self.available();
        if (remaining > 0) {
            std.mem.copyForwards(u8, self.buf[0..remaining], self.buf[self.pos..self.buf_len]);
        }
        self.buf_len = remaining;
        self.pos = 0;

        const n = try self.file.readPositionalAll(self.io, self.buf[self.buf_len..], self.read_pos);
        self.buf_len += n;
        self.read_pos += n;
    }
};

pub fn replayWal(io: Io, dir: []const u8, min_sequence: u64, callback: anytype) !u64 {
    comptime {
        if (!@hasDecl(@TypeOf(callback.*), "apply")) {
            @compileError("replayWal callback must have a pub fn apply(self, ReplayEntry) !void method");
        }
    }
    var reader = (try WalReader.init(io, dir)) orelse return 0;
    defer reader.close();

    var last_seq: u64 = 0;
    var next_sequence: u64 = min_sequence + 1;

    while (try reader.next()) |entry| {
        if (entry.sequence > min_sequence) {
            // Entries above the checkpoint must continue it without a hole. A hole means this
            // WAL does not belong to this store.dat (an older backup beside a newer WAL, or a WAL
            // from another store): replaying across it would apply a suffix to the wrong base.
            // Entries at or below the checkpoint are skipped and may start anywhere, because a
            // checkpoint that crashed before truncating leaves them behind.
            if (entry.sequence != next_sequence) {
                log.warn("WAL gap: the store is checkpointed at sequence {d} but the next WAL entry is {d}", .{ next_sequence - 1, entry.sequence });
                return error.WalGap;
            }
            try callback.apply(entry);
            next_sequence += 1;
        }
        last_seq = entry.sequence;
    }

    return last_seq;
}

fn resetTestDir(tmp_dir: []const u8) void {
    Io.Dir.cwd().deleteTree(std.testing.io, tmp_dir) catch {};
    Io.Dir.createDirAbsolute(std.testing.io, tmp_dir, .default_dir) catch {};
}

fn removeTestDir(tmp_dir: []const u8) void {
    Io.Dir.cwd().deleteTree(std.testing.io, tmp_dir) catch {};
}

fn openTestWal(tmp_dir: []const u8, mode: Io.Dir.OpenFileOptions.Mode) !Io.File {
    const path = try Io.Dir.path.join(std.testing.allocator, &.{ tmp_dir, "wal.bin" });
    defer std.testing.allocator.free(path);
    return Io.Dir.cwd().openFile(std.testing.io, path, .{ .mode = mode });
}

test "write and read back WAL entries" {
    const tmp_dir = "/tmp/wal_replay_test_rw";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        var writer = try wal.WalWriter.init(std.testing.io, std.testing.allocator, tmp_dir, 32, 0, true);
        defer writer.deinit();

        _ = try writer.append(test_op, "category-one");
        _ = try writer.append(test_op, "link-data-here");
        _ = try writer.append(test_op, "updated-category");
        try writer.sync();
    }

    {
        var reader = (try WalReader.init(std.testing.io, tmp_dir)).?;
        defer reader.close();

        const e1 = (try reader.next()).?;
        try std.testing.expectEqual(@as(u64, 1), e1.sequence);
        try std.testing.expectEqual(test_op, e1.op_code);
        try std.testing.expectEqualSlices(u8, "category-one", e1.data);

        const e2 = (try reader.next()).?;
        try std.testing.expectEqual(@as(u64, 2), e2.sequence);
        try std.testing.expectEqual(test_op, e2.op_code);
        try std.testing.expectEqualSlices(u8, "link-data-here", e2.data);

        const e3 = (try reader.next()).?;
        try std.testing.expectEqual(@as(u64, 3), e3.sequence);
        try std.testing.expectEqual(test_op, e3.op_code);
        try std.testing.expectEqualSlices(u8, "updated-category", e3.data);

        const e4_opt = try reader.next();
        try std.testing.expect(e4_opt == null);
    }
}

test "reader returns null for nonexistent WAL" {
    const reader = try WalReader.init(std.testing.io, "/tmp/wal_replay_nonexistent_dir_12345");
    try std.testing.expect(reader == null);
}

test "replay with min_sequence filter" {
    const tmp_dir = "/tmp/wal_replay_test_filter";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        var writer = try wal.WalWriter.init(std.testing.io, std.testing.allocator, tmp_dir, 32, 0, true);
        defer writer.deinit();

        _ = try writer.append(test_op, "first");
        _ = try writer.append(test_op, "second");
        _ = try writer.append(test_op, "third");
        _ = try writer.append(test_op, "fourth");
        try writer.sync();
    }

    const Collector = struct {
        count: usize = 0,

        pub fn apply(self: *@This(), entry: ReplayEntry) !void {
            _ = entry;
            self.count += 1;
        }
    };

    var collector = Collector{};
    const last_seq = try replayWal(std.testing.io, tmp_dir, 2, &collector);
    try std.testing.expectEqual(@as(u64, 4), last_seq);
    try std.testing.expectEqual(@as(usize, 2), collector.count);
}

test "corrupted entry stops replay" {
    const tmp_dir = "/tmp/wal_replay_test_corrupt";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        var writer = try wal.WalWriter.init(std.testing.io, std.testing.allocator, tmp_dir, 32, 0, true);
        defer writer.deinit();

        _ = try writer.append(test_op, "valid-entry");
        try writer.sync();
    }

    {
        const file = try openTestWal(tmp_dir, .read_write);
        defer file.close(std.testing.io);

        const end = try file.length(std.testing.io);

        const bad_header = wal.WalEntryHeader{
            .sequence = 99,
            .op_code = test_op,
            .data_len = 5,
            .checksum = 0xDEADBEEF,
        };
        const header_bytes: *const [wal.HEADER_SIZE]u8 = @ptrCast(&bad_header);
        try file.writePositionalAll(std.testing.io, header_bytes, end);
        try file.writePositionalAll(std.testing.io, "hello", end + wal.HEADER_SIZE);
    }

    {
        var reader = (try WalReader.init(std.testing.io, tmp_dir)).?;
        defer reader.close();

        const e1 = (try reader.next()).?;
        try std.testing.expectEqual(@as(u64, 1), e1.sequence);
        try std.testing.expectEqualSlices(u8, "valid-entry", e1.data);

        const e2 = try reader.next();
        try std.testing.expect(e2 == null);
    }
}

const TestCollector = struct {
    seqs: [256]u64 = undefined,
    count: usize = 0,

    pub fn apply(self: *@This(), entry: ReplayEntry) !void {
        if (self.count >= self.seqs.len) return;
        self.seqs[self.count] = entry.sequence;
        self.count += 1;
    }
};

test "wal_replay: empty WAL replays cleanly" {
    const tmp_dir = "/tmp/wal_replay_test_empty";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    const path = try Io.Dir.path.join(std.testing.allocator, &.{ tmp_dir, "wal.bin" });
    defer std.testing.allocator.free(path);
    const f = try Io.Dir.cwd().createFile(std.testing.io, path, .{});
    f.close(std.testing.io);

    var collector = TestCollector{};
    const last = try replayWal(std.testing.io, tmp_dir, 0, &collector);
    try std.testing.expectEqual(@as(u64, 0), last);
    try std.testing.expectEqual(@as(usize, 0), collector.count);
}

test "wal_replay: single entry replays once with correct payload" {
    const tmp_dir = "/tmp/wal_replay_test_single";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        var writer = try wal.WalWriter.init(std.testing.io, std.testing.allocator, tmp_dir, 32, 0, true);
        defer writer.deinit();
        _ = try writer.append(test_op, "only-entry");
        try writer.sync();
    }

    const Capture = struct {
        seen_seq: u64 = 0,
        seen_data: [64]u8 = undefined,
        seen_data_len: usize = 0,

        pub fn apply(self: *@This(), entry: ReplayEntry) !void {
            self.seen_seq = entry.sequence;
            @memcpy(self.seen_data[0..entry.data.len], entry.data);
            self.seen_data_len = entry.data.len;
        }
    };
    var cap = Capture{};
    const last = try replayWal(std.testing.io, tmp_dir, 0, &cap);
    try std.testing.expectEqual(@as(u64, 1), last);
    try std.testing.expectEqual(@as(u64, 1), cap.seen_seq);
    try std.testing.expectEqualSlices(u8, "only-entry", cap.seen_data[0..cap.seen_data_len]);
}

test "wal_replay: multi-entry replay preserves sequence order" {
    const tmp_dir = "/tmp/wal_replay_test_multi";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        var writer = try wal.WalWriter.init(std.testing.io, std.testing.allocator, tmp_dir, 32, 0, true);
        defer writer.deinit();
        var buf: [16]u8 = undefined;
        for (0..50) |i| {
            const data = try std.fmt.bufPrint(&buf, "ent-{d}", .{i});
            _ = try writer.append(test_op, data);
        }
        try writer.sync();
    }

    var collector = TestCollector{};
    const last = try replayWal(std.testing.io, tmp_dir, 0, &collector);
    try std.testing.expectEqual(@as(u64, 50), last);
    try std.testing.expectEqual(@as(usize, 50), collector.count);
    for (collector.seqs[0..collector.count], 0..) |seq, i| {
        try std.testing.expectEqual(@as(u64, i + 1), seq);
    }
}

test "wal_replay: torn tail discards partial entry without error" {
    const tmp_dir = "/tmp/wal_replay_test_torntail";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        var writer = try wal.WalWriter.init(std.testing.io, std.testing.allocator, tmp_dir, 32, 0, true);
        defer writer.deinit();
        for (0..10) |i| {
            var buf: [16]u8 = undefined;
            const data = try std.fmt.bufPrint(&buf, "row-{d}", .{i});
            _ = try writer.append(test_op, data);
        }
        try writer.sync();
    }

    {
        const f = try openTestWal(tmp_dir, .read_write);
        defer f.close(std.testing.io);
        try f.setLength(std.testing.io, 9 * 29 + 5);
    }

    var collector = TestCollector{};
    const last = try replayWal(std.testing.io, tmp_dir, 0, &collector);
    try std.testing.expectEqual(@as(usize, 9), collector.count);
    try std.testing.expectEqual(@as(u64, 9), last);
}

test "wal_replay: idempotent on second pass" {
    const tmp_dir = "/tmp/wal_replay_test_idem";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    {
        var writer = try wal.WalWriter.init(std.testing.io, std.testing.allocator, tmp_dir, 32, 0, true);
        defer writer.deinit();
        _ = try writer.append(test_op, "first");
        _ = try writer.append(test_op, "second");
        _ = try writer.append(test_op, "third");
        try writer.sync();
    }

    var c1 = TestCollector{};
    _ = try replayWal(std.testing.io, tmp_dir, 0, &c1);
    var c2 = TestCollector{};
    _ = try replayWal(std.testing.io, tmp_dir, 0, &c2);

    try std.testing.expectEqual(c1.count, c2.count);
    for (c1.seqs[0..c1.count], c2.seqs[0..c2.count]) |a, b| {
        try std.testing.expectEqual(a, b);
    }
}

test "wal_replay: oversized entry terminates replay cleanly" {
    const tmp_dir = "/tmp/wal_replay_test_toolarge";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);

    const path = try Io.Dir.path.join(std.testing.allocator, &.{ tmp_dir, "wal.bin" });
    defer std.testing.allocator.free(path);
    const f = try Io.Dir.cwd().createFile(std.testing.io, path, .{ .read = true, .truncate = true });
    defer f.close(std.testing.io);

    const bogus_header = wal.WalEntryHeader{
        .sequence = 1,
        .op_code = test_op,
        .data_len = 100 * 1024 * 1024,
        .checksum = 0,
    };
    const header_bytes: *const [wal.HEADER_SIZE]u8 = @ptrCast(&bogus_header);
    try f.writePositionalAll(std.testing.io, header_bytes, 0);

    var reader = (try WalReader.init(std.testing.io, tmp_dir)).?;
    defer reader.close();
    try std.testing.expectEqual(@as(?ReplayEntry, null), try reader.next());
}

const FuzzNoopApplier = struct {
    pub fn apply(self: *FuzzNoopApplier, entry: ReplayEntry) !void {
        _ = self;
        _ = entry;
    }
};

fn fuzzWalReaderOne(_: void, smith: *std.testing.Smith) anyerror!void {
    var input_buf: [4096]u8 = undefined;
    const input = input_buf[0..smith.slice(&input_buf)];

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile(std.testing.io, "wal.bin", .{});
        defer f.close(std.testing.io);
        try f.writePositionalAll(std.testing.io, input, 0);
    }
    const dir_path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(dir_path);

    var applier = FuzzNoopApplier{};
    _ = replayWal(std.testing.io, dir_path, 0, &applier) catch {};
}

test "fuzz: WAL reader tolerates arbitrary file bytes" {
    try std.testing.fuzz({}, fuzzWalReaderOne, .{
        .corpus = &.{
            &.{},
            &[_]u8{ 1, 0, 0, 0, 0, 0, 0, 0 },
            &[_]u8{ 0xFF, 0xFF, 0xFF, 0xFF },
        },
    });
}

fn writeRawEntries(tmp_dir: []const u8, sequences: []const u64) !void {
    const path = try Io.Dir.path.join(std.testing.allocator, &.{ tmp_dir, "wal.bin" });
    defer std.testing.allocator.free(path);
    const file = try Io.Dir.cwd().createFile(std.testing.io, path, .{ .read = true, .truncate = true });
    defer file.close(std.testing.io);

    var offset: u64 = 0;
    for (sequences) |sequence| {
        const data = "entry";
        const header = wal.WalEntryHeader{
            .sequence = sequence,
            .op_code = test_op,
            .data_len = data.len,
            .checksum = std.hash.crc.Crc32.hash(data),
        };
        try file.writePositionalAll(std.testing.io, std.mem.asBytes(&header), offset);
        try file.writePositionalAll(std.testing.io, data, offset + wal.HEADER_SIZE);
        offset += wal.HEADER_SIZE + data.len;
    }
}

test "wal_replay: a gap between the checkpoint and the first entry above it is refused" {
    // Goal: replay must refuse a WAL that does not continue the checkpointed sequence, and still
    // accept one whose entries all sit at or below it. Method: write entries 5 and 6 by hand and
    // replay them over checkpoints at 2 (a gap), 4 (contiguous) and 6 (nothing left to apply).
    const tmp_dir = "/tmp/wal_replay_test_gap";
    resetTestDir(tmp_dir);
    defer removeTestDir(tmp_dir);
    try writeRawEntries(tmp_dir, &.{ 5, 6 });

    var refused = TestCollector{};
    try std.testing.expectError(error.WalGap, replayWal(std.testing.io, tmp_dir, 2, &refused));
    try std.testing.expectEqual(@as(usize, 0), refused.count);

    var contiguous = TestCollector{};
    try std.testing.expectEqual(@as(u64, 6), try replayWal(std.testing.io, tmp_dir, 4, &contiguous));
    try std.testing.expectEqual(@as(usize, 2), contiguous.count);

    var covered = TestCollector{};
    try std.testing.expectEqual(@as(u64, 6), try replayWal(std.testing.io, tmp_dir, 6, &covered));
    try std.testing.expectEqual(@as(usize, 0), covered.count);
}
