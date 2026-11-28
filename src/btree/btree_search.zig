const std = @import("std");
const page = @import("../page.zig");
const btree = @import("btree.zig");

const PageId = page.PageId;
const Page = page.Page;
const INVALID_PAGE = page.INVALID_PAGE;

const BPlusTree = btree.BPlusTree;
const PathStack = btree.PathStack;
const LeafWithPath = btree.LeafWithPath;
const BTreeError = btree.BTreeError;
const MAX_ENTRIES_PER_PAGE = btree.MAX_ENTRIES_PER_PAGE;
const compareKeys = btree.compareKeys;
const slotsFromConstPage = btree.slotsFromConstPage;
const isLeaf = btree.isLeaf;

pub fn search(self: *BPlusTree, key: []const u8, out_buf: []u8) !?[]const u8 {
    self.lock.lockSharedUncancelable(self.io);
    defer self.lock.unlockShared(self.io);

    if (self.root_page == INVALID_PAGE) return null;

    const leaf_id = try findLeaf(self, key);
    const pg = try self.cache.getPage(leaf_id);
    defer self.cache.unpinPage(leaf_id);

    const count = pg.header.key_count;
    const slots = slotsFromConstPage(pg);

    for (0..count) |i| {
        const slot = slots[i];
        const k = page.getKeyAt(pg, slot);
        const ord = compareKeys(k, key);
        if (ord == .eq) {
            const val = page.getValueAt(pg, slot);
            if (out_buf.len < val.len) return error.BufferTooSmall;
            @memcpy(out_buf[0..val.len], val);
            return out_buf[0..val.len];
        }
        if (ord == .gt) break;
    }

    return null;
}

pub fn findLeaf(self: *BPlusTree, key: []const u8) !PageId {
    var current = self.root_page;
    if (current == 0) return BTreeError.Corrupted;

    for (0..btree.MAX_DEPTH) |_| {
        const pg = try self.cache.getPage(current);

        if (isLeaf(pg)) {
            self.cache.unpinPage(current);
            return current;
        }

        const count = pg.header.key_count;
        const slots = slotsFromConstPage(pg);

        var child: PageId = INVALID_PAGE;
        var found = false;

        for (0..count) |i| {
            const slot = slots[i];
            const k = page.getKeyAt(pg, slot);
            if (compareKeys(key, k) == .lt) {
                const val = page.getValueAt(pg, slot);
                child = btree.readPageId(val);
                found = true;
                break;
            }
        }

        if (!found) {
            child = pg.header.right_sibling;
        }

        self.cache.unpinPage(current);
        if (child == INVALID_PAGE or child == 0) return BTreeError.Corrupted;
        current = child;
    }
    // A descent longer than any real tree has followed a child pointer back up the tree.
    return BTreeError.Corrupted;
}

pub fn findLeafWithPath(self: *BPlusTree, key: []const u8) !LeafWithPath {
    var current = self.root_page;
    var path = PathStack{};

    for (0..btree.MAX_DEPTH) |_| {
        const pg = try self.cache.getPage(current);

        if (isLeaf(pg)) {
            self.cache.unpinPage(current);
            return LeafWithPath{ .leaf = current, .path = path };
        }

        path.push(current);

        const count = pg.header.key_count;
        const slots = slotsFromConstPage(pg);

        if (count > MAX_ENTRIES_PER_PAGE) {
            std.debug.print(
                "btree: corrupt internal page {d}: key_count={d} > MAX={d}\n",
                .{ current, count, MAX_ENTRIES_PER_PAGE },
            );
            self.cache.unpinPage(current);
            return BTreeError.Corrupted;
        }
        for (0..count) |i| {
            const slot = slots[i];
            if (slot.key_offset >= page.BODY_SIZE or
                slot.key_len == 0 or
                @as(u32, slot.key_offset) + @as(u32, slot.key_len) > page.BODY_SIZE)
            {
                std.debug.print(
                    "btree: corrupt slot in internal page {d}: i={d} key_offset={d} key_len={d} BODY_SIZE={d}\n",
                    .{ current, i, slot.key_offset, slot.key_len, page.BODY_SIZE },
                );
                self.cache.unpinPage(current);
                return BTreeError.Corrupted;
            }
        }

        var child: PageId = INVALID_PAGE;
        var found = false;

        for (0..count) |i| {
            const slot = slots[i];
            const k = page.getKeyAt(pg, slot);
            if (compareKeys(key, k) == .lt) {
                const val = page.getValueAt(pg, slot);
                child = btree.readPageId(val);
                found = true;
                break;
            }
        }

        if (!found) {
            child = pg.header.right_sibling;
        }

        self.cache.unpinPage(current);
        if (child == INVALID_PAGE) return BTreeError.Corrupted;
        current = child;
    }
    return BTreeError.Corrupted;
}

pub fn findInsertPos(_: *BPlusTree, pg: *const Page, key: []const u8) u32 {
    const count = pg.header.key_count;
    const slots = slotsFromConstPage(pg);

    for (0..count) |i| {
        const slot = slots[i];
        const k = page.getKeyAt(pg, slot);
        if (compareKeys(key, k) == .lt) return @intCast(i);
    }
    return count;
}

const page_cache = @import("../page_cache.zig");
const freelist = @import("../freelist.zig");

fn createTempFile(name: []const u8) !std.Io.File {
    return std.Io.Dir.cwd().createFile(std.testing.io, name, .{
        .read = true,
        .truncate = true,
    });
}

test "insert and search" {
    const path = "/tmp/test_btree_basic.db";
    const file = try createTempFile(path);
    defer file.close(std.testing.io);
    defer std.Io.Dir.cwd().deleteFile(std.testing.io, path) catch {};

    var cache = try page_cache.PageCache.init(std.testing.io, std.testing.allocator, file, 64);
    defer cache.deinit();
    var fl = freelist.FreeList.init(std.testing.io, &cache, INVALID_PAGE);

    var tree = BPlusTree.init(std.testing.io, &cache, &fl, INVALID_PAGE);

    try tree.insert("hello", "world");
    try tree.insert("foo", "bar");
    try tree.insert("zig", "lang");

    var sb: [page.PAGE_SIZE]u8 = undefined;

    const v1 = try tree.search("hello", &sb);
    try std.testing.expect(v1 != null);
    try std.testing.expectEqualSlices(u8, "world", v1.?);

    const v2 = try tree.search("foo", &sb);
    try std.testing.expect(v2 != null);
    try std.testing.expectEqualSlices(u8, "bar", v2.?);

    const v3 = try tree.search("zig", &sb);
    try std.testing.expect(v3 != null);
    try std.testing.expectEqualSlices(u8, "lang", v3.?);

    const v4 = try tree.search("missing", &sb);
    try std.testing.expect(v4 == null);
}

test "range scan" {
    const path = "/tmp/test_btree_range.db";
    const file = try createTempFile(path);
    defer file.close(std.testing.io);
    defer std.Io.Dir.cwd().deleteFile(std.testing.io, path) catch {};

    var cache = try page_cache.PageCache.init(std.testing.io, std.testing.allocator, file, 64);
    defer cache.deinit();
    var fl = freelist.FreeList.init(std.testing.io, &cache, INVALID_PAGE);

    var tree = BPlusTree.init(std.testing.io, &cache, &fl, INVALID_PAGE);

    try tree.insert("a", "1");
    try tree.insert("b", "2");
    try tree.insert("c", "3");
    try tree.insert("d", "4");
    try tree.insert("e", "5");

    var iter = try tree.rangeScan("b", "d");
    defer iter.deinit();
    var n: usize = 0;
    while (try iter.next()) |_| {
        n += 1;
    }

    try std.testing.expectEqual(@as(usize, 2), n);
}

fn buildTestTree(tmp: *std.testing.TmpDir, cache: *page_cache.PageCache, fl: *freelist.FreeList, tree: *BPlusTree) !std.Io.File {
    const file = try tmp.dir.createFile(std.testing.io, "tree.db", .{ .read = true });
    errdefer file.close(std.testing.io);
    try file.setLength(std.testing.io, page.PAGE_SIZE);
    cache.* = try page_cache.PageCache.init(std.testing.io, std.testing.allocator, file, 1024);
    errdefer cache.deinit();
    fl.* = freelist.FreeList.init(std.testing.io, cache, INVALID_PAGE);
    tree.* = BPlusTree.init(std.testing.io, cache, fl, INVALID_PAGE);
    var key: [8]u8 = undefined;
    for (0..2000) |i| {
        std.mem.writeInt(u64, &key, i, .big);
        try tree.insert(&key, &key);
    }
    return file;
}

test "a descent through an internal page that points back at itself returns Corrupted" {
    // Goal: search and insert must end on a child cycle instead of spinning under the tree lock.
    // Method: make the root's rightmost child pointer refer to the root, then search and insert
    // a key that routes through that pointer.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var cache: page_cache.PageCache = undefined;
    var fl: freelist.FreeList = undefined;
    var tree: BPlusTree = undefined;
    const file = try buildTestTree(&tmp, &cache, &fl, &tree);
    defer file.close(std.testing.io);
    defer cache.deinit();

    const root = tree.root_page;
    {
        const pg = try cache.getPageMut(root);
        defer cache.unpinPage(root);
        pg.header.right_sibling = root;
    }
    var key: [8]u8 = undefined;
    std.mem.writeInt(u64, &key, 1999, .big);
    var value_buffer: [64]u8 = undefined;
    try std.testing.expectError(error.Corrupted, tree.search(&key, &value_buffer));
    tree.cached_rightmost_leaf = INVALID_PAGE;
    std.mem.writeInt(u64, &key, 5000, .big);
    try std.testing.expectError(error.Corrupted, tree.insert(&key, "v"));
}

test "insert refuses an internal page whose separator slot is malformed" {
    // Goal: the internal-page checks in findLeafWithPath must stop a write descending through a
    // page already in the cache with a broken slot. Method: give the root's first separator a
    // zero key length and insert through it.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var cache: page_cache.PageCache = undefined;
    var fl: freelist.FreeList = undefined;
    var tree: BPlusTree = undefined;
    const file = try buildTestTree(&tmp, &cache, &fl, &tree);
    defer file.close(std.testing.io);
    defer cache.deinit();

    const root = tree.root_page;
    {
        const pg = try cache.getPageMut(root);
        defer cache.unpinPage(root);
        try std.testing.expect(btree.isInternal(pg));
        page.getSlotsMut(pg)[0].key_len = 0;
    }
    tree.cached_rightmost_leaf = INVALID_PAGE;
    var key: [8]u8 = undefined;
    std.mem.writeInt(u64, &key, 7, .big);
    try std.testing.expectError(error.Corrupted, tree.insert(&key, "v"));
    try std.testing.expectError(error.Corrupted, tree.delete(&key));
}
