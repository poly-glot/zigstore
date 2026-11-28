const std = @import("std");

const NUM_OCTAVES: usize = 64;
const SUB_BUCKET_BITS: u6 = 6;
const SUB_BUCKETS: usize = 1 << SUB_BUCKET_BITS;

pub const AtomicHistogram = struct {
    buckets: [NUM_OCTAVES][SUB_BUCKETS]std.atomic.Value(u64) =
        @splat(@splat(std.atomic.Value(u64).init(0))),
    total_count: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    sum: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    max_recorded: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),

    pub fn recordValue(self: *AtomicHistogram, ns: u64) void {
        _ = self.total_count.fetchAdd(1, .monotonic);
        _ = self.sum.fetchAdd(ns, .monotonic);

        _ = self.max_recorded.fetchMax(ns, .monotonic);

        const o: u6 = if (ns == 0) 0 else @intCast(63 - @clz(ns));
        const offset: u64 = if (ns == 0) 0 else ns - (@as(u64, 1) << o);
        const sub: u64 = if (o >= SUB_BUCKET_BITS) offset >> (o - SUB_BUCKET_BITS) else (offset << SUB_BUCKET_BITS) >> o;
        _ = self.buckets[o][@intCast(sub)].fetchAdd(1, .monotonic);
    }

    pub fn percentile(self: *const AtomicHistogram, pct: f64) u64 {
        const total = self.total_count.load(.monotonic);
        if (total == 0) return 0;
        const target = @as(u64, @intFromFloat(@as(f64, @floatFromInt(total)) * pct / 100.0));
        var cum: u64 = 0;
        var o: usize = 0;
        while (o < NUM_OCTAVES) : (o += 1) {
            var s: usize = 0;
            while (s < SUB_BUCKETS) : (s += 1) {
                cum += self.buckets[o][s].load(.monotonic);
                if (cum >= target) return bucketFloor(@intCast(o), s);
            }
        }
        return self.max_recorded.load(.monotonic);
    }

    fn bucketFloor(o: u6, s: usize) u64 {
        if (o == 0) return s;
        const base: u64 = @as(u64, 1) << o;
        if (o >= SUB_BUCKET_BITS) return base + s * (base >> SUB_BUCKET_BITS);
        return base + ((s * base) >> SUB_BUCKET_BITS);
    }

    pub fn samples(self: *const AtomicHistogram) u64 {
        return self.total_count.load(.monotonic);
    }

    pub fn maxValue(self: *const AtomicHistogram) u64 {
        return self.max_recorded.load(.monotonic);
    }

    pub fn mean(self: *const AtomicHistogram) u64 {
        const total = self.total_count.load(.monotonic);
        if (total == 0) return 0;
        return self.sum.load(.monotonic) / total;
    }
};

test "AtomicHistogram: percentile resolution within 2% of true value" {
    var h: AtomicHistogram = .{};
    var i: u64 = 0;
    while (i < 1000) : (i += 1) {
        h.recordValue(1_000 + i * 1_000);
    }
    const p50 = h.percentile(50.0);
    try std.testing.expect(p50 > 490_000 and p50 < 510_000);
    const p99 = h.percentile(99.0);
    try std.testing.expect(p99 > 970_000 and p99 < 1_010_000);
}

test "AtomicHistogram: zero samples yields zero percentiles" {
    const h: AtomicHistogram = .{};
    try std.testing.expectEqual(@as(u64, 0), h.percentile(50));
    try std.testing.expectEqual(@as(u64, 0), h.percentile(99));
    try std.testing.expectEqual(@as(u64, 0), h.mean());
    try std.testing.expectEqual(@as(u64, 0), h.samples());
}

test "AtomicHistogram: concurrent recordValue from multiple threads" {
    var h: AtomicHistogram = .{};

    const Worker = struct {
        fn run(hist: *AtomicHistogram, base: u64) void {
            var i: u64 = 0;
            while (i < 1000) : (i += 1) {
                hist.recordValue(base + i);
            }
        }
    };

    var t1 = try std.Thread.spawn(.{}, Worker.run, .{ &h, @as(u64, 1_000) });
    var t2 = try std.Thread.spawn(.{}, Worker.run, .{ &h, @as(u64, 2_000) });
    var t3 = try std.Thread.spawn(.{}, Worker.run, .{ &h, @as(u64, 3_000) });
    t1.join();
    t2.join();
    t3.join();

    try std.testing.expectEqual(@as(u64, 3_000), h.samples());
    try std.testing.expect(h.maxValue() >= 3_999);
}

test "AtomicHistogram: percentiles keep their resolution for samples above 4.29 s" {
    var h: AtomicHistogram = .{};
    for (0..100) |_| h.recordValue(60 * std.time.ns_per_s);

    const p50 = h.percentile(50.0);
    try std.testing.expect(p50 > 59 * std.time.ns_per_s);
    try std.testing.expect(p50 <= 60 * std.time.ns_per_s);
}

test "AtomicHistogram: recordValue accepts every u64, up to the largest" {
    var h: AtomicHistogram = .{};
    h.recordValue(std.math.maxInt(u64));
    h.recordValue((1 << 58) + (1 << 31));

    try std.testing.expectEqual(@as(u64, 2), h.samples());
    try std.testing.expectEqual(@as(u64, std.math.maxInt(u64)), h.maxValue());
    try std.testing.expect(h.percentile(100.0) >= 1 << 63);
}

test "AtomicHistogram: values below one sub-bucket span land in their own bucket floor" {
    var h: AtomicHistogram = .{};
    h.recordValue(40);
    try std.testing.expectEqual(@as(u64, 40), h.percentile(100.0));
}
