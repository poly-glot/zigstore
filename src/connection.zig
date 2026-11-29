const std = @import("std");
const sys = @import("sys.zig");

pub const Phase = enum(u8) {
    empty,
    reading_request,
    writing_response,
    /// The response bytes are staged in response_buf but withheld until the WAL's durable
    /// watermark (and, when gate_quorum_seq != 0, the quorum watermark) reach the connection's
    /// gate. Deferred-response mode only; excluded from the idle sweep. The owning reactor is
    /// single-threaded, so no other thread ever touches a parked connection.
    awaiting_durability,
};

pub const REQUEST_BUF_SIZE = 65536;
pub const RESPONSE_BUF_SIZE = 262144;

pub const BufferPair = struct {
    request_buf: [REQUEST_BUF_SIZE]u8 = undefined,
    response_buf: [RESPONSE_BUF_SIZE]u8 = undefined,
};

comptime {
    if (@sizeOf(BufferPair) % (64 * 1024) != 0) {
        @compileError("BufferPair must be whole OS pages (up to 64 KiB) so a reactor can hand a released pair's pages back");
    }
}

pub const Connection = struct {
    fd: sys.fd_t = -1,
    phase: Phase = .empty,
    buf: ?*BufferPair = null,
    bytes_read: usize = 0,
    bytes_written: usize = 0,
    response_len: usize = 0,
    last_activity: i64 = 0,
    armed_for_write: bool = false,
    gate_durable_seq: u64 = 0,
    gate_quorum_seq: u64 = 0,
    parked_at_ms: i64 = 0,

    pub fn reset(self: *Connection) void {
        self.fd = -1;
        self.phase = .empty;
        self.buf = null;
        self.bytes_read = 0;
        self.bytes_written = 0;
        self.response_len = 0;
        self.last_activity = 0;
        self.armed_for_write = false;
        self.gate_durable_seq = 0;
        self.gate_quorum_seq = 0;
        self.parked_at_ms = 0;
    }

    pub fn isActive(self: *const Connection) bool {
        return self.phase != .empty;
    }

    pub fn writeChunk(self: *Connection) !bool {
        if (self.bytes_written >= self.response_len) return true;

        const bp = self.buf orelse return error.NotOpenForWriting;
        const remaining = bp.response_buf[self.bytes_written..self.response_len];
        const n = sys.write(self.fd, remaining) catch |err| switch (err) {
            error.WouldBlock => return false,
            else => return err,
        };

        if (n == 0) return error.ConnectionReset;

        self.bytes_written += n;
        return self.bytes_written >= self.response_len;
    }
};

test "Connection default state" {
    const conn = Connection{};
    try std.testing.expect(!conn.isActive());
    try std.testing.expectEqual(Phase.empty, conn.phase);
    try std.testing.expectEqual(@as(sys.fd_t, -1), conn.fd);
    try std.testing.expectEqual(@as(?*BufferPair, null), conn.buf);
}

test "Connection reset" {
    var bp = BufferPair{};
    var conn = Connection{};
    conn.fd = 5;
    conn.phase = .reading_request;
    conn.buf = &bp;
    conn.bytes_read = 100;
    conn.reset();
    try std.testing.expect(!conn.isActive());
    try std.testing.expectEqual(@as(sys.fd_t, -1), conn.fd);
    try std.testing.expectEqual(@as(usize, 0), conn.bytes_read);
    try std.testing.expectEqual(@as(?*BufferPair, null), conn.buf);
}

test "Connection last_activity resets to zero" {
    var conn = Connection{};
    conn.fd = 3;
    conn.phase = .reading_request;
    conn.last_activity = 1000;
    conn.reset();
    try std.testing.expectEqual(@as(i64, 0), conn.last_activity);
}
