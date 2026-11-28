const std = @import("std");

const log = std.log.scoped(.server_config);

const Cidr = struct { network: u32, prefix: u6 };

/// Generic server bootstrap configuration: bind address, thread/cache sizing,
/// durability cadence, and the trust-list that gates non-loopback connections.
///
/// Reads only the engine-neutral `ZIGSTORE_*` environment keys. Application
/// knobs (data-dir semantics, repair/subtree thresholds) stay in the app's own
/// config; this struct never sees them.
pub const ServerConfig = struct {
    port: u16 = 8080,
    bind_address: [4]u8 = .{ 127, 0, 0, 1 },
    cache_size_mb: u32 = 256,
    thread_count: u32 = 0,
    snapshot_interval_s: u32 = 300,
    wal_sync_interval_ms: u32 = 50,
    wal_batch_size: u32 = 256,
    trusted_ips: [MAX_TRUSTED_IPS][4]u8 = undefined,
    trusted_count: u8 = 0,
    trusted_cidrs: [MAX_TRUSTED_IPS]Cidr = undefined,
    trusted_cidr_count: u8 = 0,

    const MAX_TRUSTED_IPS = 16;

    /// Build a config from the process environment map `env` (`std.process.Init.environ_map`),
    /// reading keys under `prefix` (e.g. `"ZIGSTORE_"` reads `ZIGSTORE_PORT`). Numbers and IPv4
    /// octets must be plain decimal digits. An absent value keeps the struct default; an
    /// unparseable one keeps it too and logs a warning naming the key. A zero thread count
    /// resolves to the host CPU count, capped at 32.
    pub fn fromEnv(comptime prefix: []const u8, env: *const std.process.Environ.Map) ServerConfig {
        return fromEnvWarning(prefix, env, log.warn);
    }

    /// `fromEnv` with each fallback warning sent to `warn` (`log.warn`'s signature), so a test
    /// can read the text an operator sees.
    fn fromEnvWarning(
        comptime prefix: []const u8,
        env: *const std.process.Environ.Map,
        comptime warn: anytype,
    ) ServerConfig {
        const defaults = ServerConfig{};
        var config = defaults;
        config.port = envNumber(u16, env, prefix ++ "PORT", defaults.port, warn);
        config.cache_size_mb = envNumber(u32, env, prefix ++ "CACHE_SIZE_MB", defaults.cache_size_mb, warn);
        // Resolve the automatic count first so a fallback warning names the count actually used.
        const max_threads: u32 = 32;
        const thread_count_auto: u32 = @intCast(@min(std.Thread.getCpuCount() catch 8, max_threads));
        const thread_count_default = if (defaults.thread_count == 0) thread_count_auto else defaults.thread_count;
        config.thread_count = envNumber(u32, env, prefix ++ "THREAD_COUNT", thread_count_default, warn);
        if (config.thread_count == 0) config.thread_count = thread_count_auto;
        config.snapshot_interval_s = envNumber(u32, env, prefix ++ "SNAPSHOT_INTERVAL_S", defaults.snapshot_interval_s, warn);
        config.wal_sync_interval_ms = envNumber(u32, env, prefix ++ "WAL_SYNC_INTERVAL_MS", defaults.wal_sync_interval_ms, warn);
        config.wal_batch_size = envNumber(u32, env, prefix ++ "WAL_BATCH_SIZE", defaults.wal_batch_size, warn);
        if (env.get(prefix ++ "BIND")) |v| {
            config.bind_address = parseIpv4(v) orelse blk: {
                warn("{s}='{s}' is not an IPv4 address; binding {d}.{d}.{d}.{d}", .{
                    prefix ++ "BIND",         v,
                    defaults.bind_address[0], defaults.bind_address[1],
                    defaults.bind_address[2], defaults.bind_address[3],
                });
                break :blk defaults.bind_address;
            };
        }
        if (env.get(prefix ++ "TRUSTED")) |v| {
            config.parseTrustedIps(v);
        }
        return config;
    }

    fn parseTrustedIps(self: *ServerConfig, raw: []const u8) void {
        var ip_count: u8 = 0;
        var cidr_count: u8 = 0;
        var rest = raw;
        while (rest.len > 0) {
            var end: usize = 0;
            while (end < rest.len and rest[end] != ',') : (end += 1) {}
            const token = std.mem.trim(u8, rest[0..end], " \t");
            rest = if (end < rest.len) rest[end + 1 ..] else &.{};

            if (token.len == 0) continue;

            if (std.mem.findScalar(u8, token, '/') != null) {
                if (cidr_count >= MAX_TRUSTED_IPS) {
                    log.warn("trusted-ip list: dropping CIDR '{s}' — exceeds MAX_TRUSTED_IPS={d}", .{ token, MAX_TRUSTED_IPS });
                    continue;
                }
                if (parseCidr(token)) |cidr| {
                    self.trusted_cidrs[cidr_count] = cidr;
                    cidr_count += 1;
                } else {
                    log.warn("trusted-ip list: ignoring unparseable CIDR token '{s}'", .{token});
                }
            } else {
                if (ip_count >= MAX_TRUSTED_IPS) {
                    log.warn("trusted-ip list: dropping '{s}' — exceeds MAX_TRUSTED_IPS={d}", .{ token, MAX_TRUSTED_IPS });
                    continue;
                }
                if (parseIpv4(token)) |ip| {
                    self.trusted_ips[ip_count] = ip;
                    ip_count += 1;
                } else {
                    log.warn("trusted-ip list: ignoring unparseable IPv4 token '{s}'", .{token});
                }
            }
        }
        self.trusted_count = ip_count;
        self.trusted_cidr_count = cidr_count;
    }

    /// True when `addr` is loopback, an exact trusted IP, or inside a trusted CIDR.
    pub fn isAllowed(self: *const ServerConfig, addr: [4]u8) bool {
        if (addr[0] == 127) return true;
        for (self.trusted_ips[0..self.trusted_count]) |trusted| {
            if (std.mem.eql(u8, &addr, &trusted)) return true;
        }
        const addr_u32 = octetsToU32(addr);
        for (self.trusted_cidrs[0..self.trusted_cidr_count]) |cidr| {
            if ((addr_u32 & maskU32(cidr.prefix)) == cidr.network) return true;
        }
        return false;
    }

    /// True when bound to a non-loopback address with no trust-list, so every
    /// non-loopback peer would be rejected.
    pub fn isProtectedMode(self: *const ServerConfig) bool {
        return self.bind_address[0] != 127 and self.trusted_count == 0 and self.trusted_cidr_count == 0;
    }
};

fn envNumber(
    comptime T: type,
    env: *const std.process.Environ.Map,
    comptime key: []const u8,
    default: T,
    comptime warn: anytype,
) T {
    const raw = env.get(key) orelse return default;
    return parseDecimal(T, raw) orelse {
        warn("{s}='{s}' is not a decimal {s}; using {d}", .{ key, raw, @typeName(T), default });
        return default;
    };
}

fn parseDecimal(comptime T: type, s: []const u8) ?T {
    if (s.len == 0) return null;
    for (s) |c| {
        if (!std.ascii.isDigit(c)) return null;
    }
    return std.fmt.parseInt(T, s, 10) catch null;
}

fn octetsToU32(a: [4]u8) u32 {
    return (@as(u32, a[0]) << 24) | (@as(u32, a[1]) << 16) | (@as(u32, a[2]) << 8) | @as(u32, a[3]);
}

fn maskU32(prefix: u6) u32 {
    if (prefix == 0) return 0;
    const shift: u5 = @intCast(32 - @as(u8, prefix));
    return @as(u32, 0xFFFFFFFF) << shift;
}

fn parseCidr(s: []const u8) ?Cidr {
    const slash = std.mem.findScalar(u8, s, '/') orelse return null;
    const ip = parseIpv4(s[0..slash]) orelse return null;
    const prefix = parseDecimal(u6, s[slash + 1 ..]) orelse return null;
    if (prefix > 32) return null;
    return Cidr{ .network = octetsToU32(ip) & maskU32(prefix), .prefix = prefix };
}

fn parseIpv4(s: []const u8) ?[4]u8 {
    var octets: [4]u8 = undefined;
    var idx: u8 = 0;
    var start: usize = 0;
    for (s, 0..) |c, i| {
        if (c == '.') {
            if (idx >= 3) return null;
            octets[idx] = parseDecimal(u8, s[start..i]) orelse return null;
            idx += 1;
            start = i + 1;
        }
    }
    if (idx != 3) return null;
    octets[3] = parseDecimal(u8, s[start..]) orelse return null;
    return octets;
}

test "parseIpv4 valid" {
    const ip = parseIpv4("192.168.1.10").?;
    try std.testing.expectEqual([4]u8{ 192, 168, 1, 10 }, ip);
}

test "parseIpv4 loopback" {
    const ip = parseIpv4("127.0.0.1").?;
    try std.testing.expectEqual([4]u8{ 127, 0, 0, 1 }, ip);
}

test "parseIpv4 invalid" {
    try std.testing.expect(parseIpv4("not.an.ip") == null);
    try std.testing.expect(parseIpv4("1.2.3") == null);
    try std.testing.expect(parseIpv4("1.2.3.4.5") == null);
    try std.testing.expect(parseIpv4("256.0.0.1") == null);
    try std.testing.expect(parseIpv4("") == null);
}

test "ServerConfig.isAllowed loopback always permitted" {
    const config = ServerConfig{};
    try std.testing.expect(config.isAllowed(.{ 127, 0, 0, 1 }));
    try std.testing.expect(config.isAllowed(.{ 127, 0, 0, 2 }));
    try std.testing.expect(config.isAllowed(.{ 127, 255, 0, 1 }));
}

test "ServerConfig.isAllowed rejects non-loopback by default" {
    const config = ServerConfig{};
    try std.testing.expect(!config.isAllowed(.{ 192, 168, 1, 1 }));
    try std.testing.expect(!config.isAllowed(.{ 10, 0, 0, 1 }));
}

test "ServerConfig.isAllowed with trusted IPs" {
    var config = ServerConfig{};
    config.trusted_ips[0] = .{ 10, 0, 0, 5 };
    config.trusted_ips[1] = .{ 192, 168, 1, 100 };
    config.trusted_count = 2;
    try std.testing.expect(config.isAllowed(.{ 10, 0, 0, 5 }));
    try std.testing.expect(config.isAllowed(.{ 192, 168, 1, 100 }));
    try std.testing.expect(!config.isAllowed(.{ 10, 0, 0, 6 }));
    try std.testing.expect(config.isAllowed(.{ 127, 0, 0, 1 }));
}

test "ServerConfig.isProtectedMode" {
    const default_config = ServerConfig{};
    try std.testing.expect(!default_config.isProtectedMode());

    var wildcard = ServerConfig{};
    wildcard.bind_address = .{ 0, 0, 0, 0 };
    try std.testing.expect(wildcard.isProtectedMode());

    var configured = ServerConfig{};
    configured.bind_address = .{ 0, 0, 0, 0 };
    configured.trusted_ips[0] = .{ 10, 0, 0, 5 };
    configured.trusted_count = 1;
    try std.testing.expect(!configured.isProtectedMode());
}

test "ServerConfig.parseTrustedIps" {
    var config = ServerConfig{};
    config.parseTrustedIps("10.0.0.1,192.168.1.50, 172.16.0.1");
    try std.testing.expectEqual(@as(u8, 3), config.trusted_count);
    try std.testing.expectEqual([4]u8{ 10, 0, 0, 1 }, config.trusted_ips[0]);
    try std.testing.expectEqual([4]u8{ 192, 168, 1, 50 }, config.trusted_ips[1]);
    try std.testing.expectEqual([4]u8{ 172, 16, 0, 1 }, config.trusted_ips[2]);
}

test "ServerConfig.parseTrustedIps separates CIDRs from exact IPs" {
    var config = ServerConfig{};
    config.parseTrustedIps("10.244.0.0/16, 10.0.1.0/24, 192.168.1.5");
    try std.testing.expectEqual(@as(u8, 1), config.trusted_count);
    try std.testing.expectEqual(@as(u8, 2), config.trusted_cidr_count);
    try std.testing.expectEqual([4]u8{ 192, 168, 1, 5 }, config.trusted_ips[0]);
}

test "isAllowed accepts an address inside a trusted CIDR" {
    var config = ServerConfig{};
    config.parseTrustedIps("10.244.0.0/16,10.0.1.0/24");
    try std.testing.expect(config.isAllowed(.{ 10, 244, 2, 14 }));
    try std.testing.expect(config.isAllowed(.{ 10, 244, 1, 200 }));
    try std.testing.expect(config.isAllowed(.{ 10, 0, 1, 53 }));
}

test "isAllowed rejects an address outside every trusted CIDR" {
    var config = ServerConfig{};
    config.parseTrustedIps("10.244.0.0/16,10.0.1.0/24");
    try std.testing.expect(!config.isAllowed(.{ 10, 245, 0, 1 }));
    try std.testing.expect(!config.isAllowed(.{ 10, 0, 2, 1 }));
    try std.testing.expect(!config.isAllowed(.{ 192, 168, 1, 1 }));
}

test "isProtectedMode is false when only a CIDR is trusted" {
    var config = ServerConfig{};
    config.bind_address = .{ 0, 0, 0, 0 };
    config.parseTrustedIps("10.244.0.0/16");
    try std.testing.expect(!config.isProtectedMode());
}

test "parseCidr rejects malformed tokens" {
    try std.testing.expect(parseCidr("10.0.0.0/33") == null);
    try std.testing.expect(parseCidr("10.0.0.0/abc") == null);
    try std.testing.expect(parseCidr("not-an-ip/24") == null);
}

test "IPv4 octets and CIDR prefixes accept only decimal digits" {
    try std.testing.expect(parseIpv4("+10.0.0.1") == null);
    try std.testing.expect(parseIpv4("1_0.0.0.1") == null);
    try std.testing.expect(parseIpv4("10.0.0.+1") == null);
    try std.testing.expect(parseIpv4("10.0.0.1 ") == null);
    try std.testing.expect(parseCidr("10.0.0.0/+8") == null);
    try std.testing.expectEqual([4]u8{ 10, 0, 0, 1 }, parseIpv4("10.0.0.1").?);
}

test "fromEnv refuses signs and separators in numeric settings and falls back with a warning" {
    var env = std.process.Environ.Map.init(std.testing.allocator);
    defer env.deinit();
    try env.put("T_PORT", "+9090");
    try env.put("T_CACHE_SIZE_MB", "1_024");
    try env.put("T_BIND", "10.0.0.5 ");
    try env.put("T_WAL_BATCH_SIZE", "80800");

    const config = ServerConfig.fromEnv("T_", &env);

    try std.testing.expectEqual(@as(u16, 8080), config.port);
    try std.testing.expectEqual(@as(u32, 256), config.cache_size_mb);
    try std.testing.expectEqual([4]u8{ 127, 0, 0, 1 }, config.bind_address);
    try std.testing.expectEqual(@as(u32, 80800), config.wal_batch_size);
}

const WarningCapture = struct {
    var text_buffer: [256]u8 = undefined;
    var text: []const u8 = "";

    fn warn(comptime format: []const u8, args: anytype) void {
        text = std.fmt.bufPrint(&text_buffer, format, args) catch "warning longer than the buffer";
    }
};

test "the THREAD_COUNT fallback warning names the thread count the server runs with" {
    // Goal: THREAD_COUNT='abc' falls back to the automatic count (the host CPU count, capped at
    // 32), and the warning must name that count, not the 0 that only means "automatic". Method:
    // capture the warning through fromEnvWarning, check it names the config's thread count, and
    // check that count matches what an explicit THREAD_COUNT=0 resolves to.
    var env = std.process.Environ.Map.init(std.testing.allocator);
    defer env.deinit();
    try env.put("T_THREAD_COUNT", "0");
    const automatic = ServerConfig.fromEnv("T_", &env);
    try env.put("T_THREAD_COUNT", "abc");
    const fallback = ServerConfig.fromEnvWarning("T_", &env, WarningCapture.warn);

    var expected_buffer: [256]u8 = undefined;
    const expected = try std.fmt.bufPrint(
        &expected_buffer,
        "T_THREAD_COUNT='abc' is not a decimal u32; using {d}",
        .{fallback.thread_count},
    );
    try std.testing.expectEqualStrings(expected, WarningCapture.text);
    try std.testing.expect(automatic.thread_count > 0);
    try std.testing.expect(automatic.thread_count <= 32);
    try std.testing.expectEqual(automatic.thread_count, fallback.thread_count);
}
