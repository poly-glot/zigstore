const std = @import("std");
const page = @import("../page.zig");
const page_cache = @import("../page_cache.zig");
const freelist = @import("../freelist.zig");
const btree = @import("btree.zig");

const PageId = page.PageId;
const Page = page.Page;
const SlotEntry = page.SlotEntry;
const INVALID_PAGE = page.INVALID_PAGE;

const BPlusTree = btree.BPlusTree;
const RangeScanIterator = btree.RangeScanIterator;
const compareKeys = btree.compareKeys;
const slotsFromConstPage = btree.slotsFromConstPage;
const isInternal = btree.isInternal;

pub fn init(io: std.Io, cache: *page_cache.PageCache, fl: *freelist.FreeList, root_page: PageId) BPlusTree {
    return BPlusTree{
        .io = io,
        .cache = cache,
        .free_list = fl,
        .root_page = root_page,
        .lock = .init,
    };
}

pub fn getRootPage(self: *const BPlusTree) PageId {
    return self.root_page;
}

pub fn entryCount(self: *BPlusTree) u64 {
    self.lock.lockSharedUncancelable(self.io);
    defer self.lock.unlockShared(self.io);
    return self.entry_count;
}

pub fn truncate(self: *BPlusTree, allocator: std.mem.Allocator) !void {
    self.lock.lockUncancelable(self.io);
    defer self.lock.unlock(self.io);

    // Install the empty root before freeing anything. Freeing dirties every page it frees, so a
    // tree larger than the cache's clean frames fails part way with CacheFull; the pages not yet
    // freed are then leaked, which is harmless, but the root never points at a freed page that
    // another tree sharing the free list could reuse.
    const new_root_id = try self.free_list.allocPage();
    const new_root = try self.cache.getPageMut(new_root_id);
    page.initLeaf(new_root, new_root_id);
    self.cache.unpinPage(new_root_id);

    const old_root = self.root_page;
    self.root_page = new_root_id;
    self.entry_count = 0;
    self.cached_rightmost_leaf = INVALID_PAGE;
    self.cached_rightmost_path = .{};

    if (old_root != INVALID_PAGE) try freeSubtree(self, allocator, old_root, 0);
}

pub fn freeSubtree(self: *BPlusTree, allocator: std.mem.Allocator, page_id: PageId, depth: u32) !void {
    if (page_id == INVALID_PAGE) return;
    // Deeper than any real tree means a child pointer leads back up: stop instead of recursing
    // until the stack runs out.
    if (depth >= btree.MAX_DEPTH) return btree.BTreeError.Corrupted;

    const pg = try self.cache.getPage(page_id);
    const internal = isInternal(pg);

    var children: std.ArrayList(PageId) = .empty;
    defer children.deinit(allocator);

    if (internal) {
        const count = pg.header.key_count;
        const slots = slotsFromConstPage(pg);
        try children.ensureTotalCapacity(allocator, count + 1);
        for (0..count) |i| {
            const v = page.getValueAt(pg, slots[i]);
            children.appendAssumeCapacity(btree.readPageId(v));
        }
        children.appendAssumeCapacity(pg.header.right_sibling);
    }
    self.cache.unpinPage(page_id);

    if (internal) {
        for (children.items) |c| try freeSubtree(self, allocator, c, depth + 1);
    }
    try self.free_list.freePage(page_id);
}

/// Open an iterator over `[start_key, end_key)`. The iterator holds the tree's shared lock until
/// `deinit`, so writers to this tree wait for it. Do not touch the same tree from the iterating
/// thread while it is open: `insert` or `delete` deadlocks at once, and even `search`,
/// `rangeScan` or `entryCount` deadlocks as soon as a writer is queued, because the lock is
/// writer-preferring and the second shared acquire waits behind that writer.
pub fn rangeScan(self: *BPlusTree, start_key: []const u8, end_key: ?[]const u8) !RangeScanIterator {
    self.lock.lockSharedUncancelable(self.io);
    errdefer self.lock.unlockShared(self.io);

    self.cache.alloc_lock.lockUncancelable(self.io);
    const hops_max: u64 = self.cache.page_count;
    self.cache.alloc_lock.unlock(self.io);

    if (self.root_page == INVALID_PAGE) {
        return RangeScanIterator{
            .io = self.io,
            .cache = self.cache,
            .current_page = INVALID_PAGE,
            .current_slot = 0,
            .end_key = end_key,
            .lock = &self.lock,
            .hops_max = hops_max,
        };
    }

    const leaf_id = try self.findLeaf(start_key);
    const pg = try self.cache.getPage(leaf_id);

    var start_slot: u32 = pg.header.key_count;
    const count = pg.header.key_count;
    const slots = slotsFromConstPage(pg);
    for (0..count) |i| {
        const slot = slots[i];
        const k = page.getKeyAt(pg, slot);
        if (compareKeys(k, start_key) != .lt) {
            start_slot = @intCast(i);
            break;
        }
    }

    self.cache.unpinPage(leaf_id);

    return RangeScanIterator{
        .io = self.io,
        .cache = self.cache,
        .current_page = leaf_id,
        .current_slot = start_slot,
        .end_key = end_key,
        .lock = &self.lock,
        .hops_max = hops_max,
    };
}

pub fn getMutablePage(self: *BPlusTree, pid: PageId) !*Page {
    return self.cache.getPageMut(pid);
}

fn createTestFile(tmp: *std.testing.TmpDir, name: []const u8) !std.Io.File {
    return tmp.dir.createFile(std.testing.io, name, .{ .read = true });
}

fn countRows(tree: *BPlusTree) !u64 {
    var iterator = try tree.rangeScan("", null);
    defer iterator.deinit();
    var rows: u64 = 0;
    while (try iterator.next()) |_| rows += 1;
    return rows;
}

test "a truncate that fails part way leaves an empty tree, never a root over freed pages" {
    // Goal: truncate must not leave the root pointing at pages already on the free list, where
    // another tree can reuse them. Method: build a tree larger than the cache's clean frames so
    // freeing it fails with CacheFull, then check the tree is empty and stays empty while a
    // second tree sharing the free list allocates pages.
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try createTestFile(&tmp, "tree.db");
    defer file.close(io);
    try file.setLength(io, page.PAGE_SIZE);
    const journal = try createTestFile(&tmp, "checkpoint.journal");
    defer journal.close(io);
    const header_page: [page.PAGE_SIZE]u8 = @splat(0);

    var cache = try page_cache.PageCache.init(io, std.testing.allocator, file, page_cache.NUM_SHARDS * 8);
    defer cache.deinit();
    var fl = freelist.FreeList.init(io, &cache, INVALID_PAGE);
    var tree = BPlusTree.init(io, &cache, &fl, INVALID_PAGE);

    var key: [8]u8 = undefined;
    const value: [400]u8 = @splat('v');
    for (0..40_000) |i| {
        std.mem.writeInt(u64, &key, i, .big);
        try tree.insert(&key, &value);
        if (cache.dirtyPressureHigh()) try cache.checkpoint(journal, &header_page);
    }
    try cache.checkpoint(journal, &header_page);

    const old_root = tree.root_page;
    try std.testing.expectError(error.CacheFull, tree.truncate(std.testing.allocator));
    try cache.checkpoint(journal, &header_page);
    try std.testing.expect(tree.root_page != old_root);
    try std.testing.expectEqual(@as(u64, 0), tree.entry_count);
    try std.testing.expectEqual(@as(u64, 0), try countRows(&tree));

    var other = BPlusTree.init(io, &cache, &fl, INVALID_PAGE);
    for (0..20_000) |i| {
        std.mem.writeInt(u64, &key, 1_000_000 + i, .big);
        try other.insert(&key, "other");
        if (cache.dirtyPressureHigh()) try cache.checkpoint(journal, &header_page);
    }
    try std.testing.expectEqual(@as(u64, 0), try countRows(&tree));
    try std.testing.expectEqual(@as(u64, 20_000), try countRows(&other));
}

fn openSiblingCycleTree(tmp: *std.testing.TmpDir, cache: *page_cache.PageCache, fl: *freelist.FreeList, tree: *BPlusTree) !std.Io.File {
    const file = try createTestFile(tmp, "tree.db");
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
    const first = try tree.findLeaf("");
    const second = blk: {
        const pg = try cache.getPage(first);
        defer cache.unpinPage(first);
        break :blk pg.header.right_sibling;
    };
    const pg = try cache.getPageMut(second);
    defer cache.unpinPage(second);
    pg.header.right_sibling = first;
    return file;
}

test "a range scan over a leaf sibling cycle ends with Corrupted" {
    // Goal: a scan must end on a looping leaf chain instead of holding the shared lock forever.
    // Method: point the second leaf back at the first and scan from the start.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var cache: page_cache.PageCache = undefined;
    var fl: freelist.FreeList = undefined;
    var tree: BPlusTree = undefined;
    const file = try openSiblingCycleTree(&tmp, &cache, &fl, &tree);
    defer file.close(std.testing.io);
    defer cache.deinit();

    var iterator = try tree.rangeScan("", null);
    defer iterator.deinit();
    var rows: u64 = 0;
    const result = while (rows < 1_000_000) : (rows += 1) {
        if (iterator.next()) |row| {
            if (row == null) break error.ScanEnded;
        } else |err| break err;
    } else error.ScanNeverEnded;
    try std.testing.expect(result == error.Corrupted);
}

const BlockedWriter = struct {
    tree: *BPlusTree,
    done: std.atomic.Value(bool) = .init(false),

    fn run(self: *BlockedWriter) void {
        self.tree.insert("m", "w") catch {};
        self.done.store(true, .release);
    }
};

test "an open range scan keeps writers to its tree out until deinit" {
    // Goal: the scan's shared lock must exclude writers, so a scan never reads a page a split is
    // rewriting. Method: open a scan, start an insert on another thread, check it has not
    // finished after a pause, then release the scan and check it finishes.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try createTestFile(&tmp, "tree.db");
    defer file.close(std.testing.io);
    try file.setLength(std.testing.io, page.PAGE_SIZE);
    var cache = try page_cache.PageCache.init(std.testing.io, std.testing.allocator, file, 1024);
    defer cache.deinit();
    var fl = freelist.FreeList.init(std.testing.io, &cache, INVALID_PAGE);
    var tree = BPlusTree.init(std.testing.io, &cache, &fl, INVALID_PAGE);
    try tree.insert("a", "1");
    try tree.insert("z", "2");

    var writer = BlockedWriter{ .tree = &tree };
    var iterator = try tree.rangeScan("", null);
    _ = try iterator.next();
    const thread = try std.Thread.spawn(.{}, BlockedWriter.run, .{&writer});
    std.testing.io.sleep(.fromMilliseconds(200), .awake) catch {};
    const finished_during_scan = writer.done.load(.acquire);
    iterator.deinit();
    thread.join();

    try std.testing.expect(!finished_during_scan);
    try std.testing.expect(writer.done.load(.acquire));
}
