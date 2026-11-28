const std = @import("std");
const page = @import("../page.zig");
const btree = @import("btree.zig");

const PageId = page.PageId;
const Page = page.Page;
const SlotEntry = page.SlotEntry;
const INVALID_PAGE = page.INVALID_PAGE;

const BPlusTree = btree.BPlusTree;
const PathStack = btree.PathStack;
const BTreeError = btree.BTreeError;
const MAX_ENTRIES_PER_PAGE = btree.MAX_ENTRIES_PER_PAGE;
const SPLIT_BUF_SIZE = btree.SPLIT_BUF_SIZE;
const Range = btree.Range;
const compareKeys = btree.compareKeys;
const slotsFromConstPage = btree.slotsFromConstPage;
const slotsFromPage = btree.slotsFromPage;
const isLeaf = btree.isLeaf;

pub fn insert(self: *BPlusTree, key: []const u8, value: []const u8) !void {
    if (key.len > btree.MAX_KEY_LEN) return BTreeError.KeyTooLarge;
    if (value.len > btree.MAX_VALUE_LEN) return BTreeError.ValueTooLarge;

    self.lock.lockUncancelable(self.io);
    defer self.lock.unlock(self.io);

    if (try tryRightmostInsert(self, key, value)) {
        self.entry_count += 1;
        return;
    }

    if (self.root_page == INVALID_PAGE) {
        const new_id = try self.free_list.allocPage();
        const pg = try self.getMutablePage(new_id);
        page.initLeaf(pg, new_id);
        try page.insertEntry(pg, key, value, 0);
        self.cache.unpinPage(new_id);
        self.root_page = new_id;
        self.cached_rightmost_leaf = new_id;
        self.cached_rightmost_path = .{};
        self.entry_count += 1;
        return;
    }

    var result = try self.findLeafWithPath(key);

    {
        const leaf_id = result.leaf;
        const pg = try self.getMutablePage(leaf_id);
        const count = pg.header.key_count;
        const slots = slotsFromPage(pg);

        for (0..count) |i| {
            const slot = slots[i];
            const k = page.getKeyAt(pg, slot);
            if (compareKeys(k, key) == .eq) {
                // Replace in place only when the new entry fits once the old slot is gone.
                // Otherwise compact or split with the old entry still on the page, so a failure
                // there leaves the old value in place.
                if (key.len + value.len <= page.freeSpace(pg)) {
                    page.removeEntry(pg, @intCast(i));
                    const pos = self.findInsertPos(pg, key);
                    page.insertEntry(pg, key, value, pos) catch unreachable;
                    self.cache.unpinPage(leaf_id);
                    return;
                }
                self.cache.unpinPage(leaf_id);
                try compactAndInsert(self, leaf_id, key, value, &result.path);
                return;
            }
        }
        self.cache.unpinPage(leaf_id);
    }

    try insertIntoLeaf(self, result.leaf, key, value, &result.path);
    self.entry_count += 1;
}

fn tryRightmostInsert(self: *BPlusTree, key: []const u8, value: []const u8) !bool {
    if (self.cached_rightmost_leaf == INVALID_PAGE) return false;

    const leaf_id = self.cached_rightmost_leaf;
    const pg = try self.getMutablePage(leaf_id);

    if (!isLeaf(pg)) {
        self.cache.unpinPage(leaf_id);
        invalidateRightmostCache(self);
        return false;
    }

    const count = pg.header.key_count;
    if (count > 0) {
        const slots = slotsFromConstPage(pg);
        const max_key = page.getKeyAt(pg, slots[count - 1]);
        if (compareKeys(key, max_key) != .gt) {
            self.cache.unpinPage(leaf_id);
            return false;
        }
    }

    page.insertEntry(pg, key, value, count) catch {
        self.cache.unpinPage(leaf_id);
        if (self.cached_rightmost_path.len > 0) {
            var path_copy = self.cached_rightmost_path;
            try splitLeaf(self, leaf_id, key, value, &path_copy);
            return true;
        }
        return false;
    };

    self.cache.unpinPage(leaf_id);
    return true;
}

fn invalidateRightmostCache(self: *BPlusTree) void {
    self.cached_rightmost_leaf = INVALID_PAGE;
    self.cached_rightmost_path = .{};
}

fn updateRightmostCache(self: *BPlusTree, new_right_leaf: PageId, path: *const PathStack) void {
    self.cached_rightmost_leaf = new_right_leaf;
    self.cached_rightmost_path = path.*;
}

fn insertIntoLeaf(self: *BPlusTree, leaf_id: PageId, key: []const u8, value: []const u8, path: *PathStack) !void {
    const pg = try self.getMutablePage(leaf_id);

    const pos = self.findInsertPos(pg, key);

    page.insertEntry(pg, key, value, pos) catch {
        self.cache.unpinPage(leaf_id);
        try splitLeaf(self, leaf_id, key, value, path);
        return;
    };

    self.cache.unpinPage(leaf_id);
}

fn splitLeaf(self: *BPlusTree, leaf_id: PageId, key: []const u8, value: []const u8, path: *PathStack) !void {
    const allocator = self.cache.allocator;
    const data_buf = try allocator.alloc(u8, SPLIT_BUF_SIZE);
    defer allocator.free(data_buf);
    const key_ranges = try allocator.alloc(Range, MAX_ENTRIES_PER_PAGE);
    defer allocator.free(key_ranges);
    const val_ranges = try allocator.alloc(Range, MAX_ENTRIES_PER_PAGE);
    defer allocator.free(val_ranges);
    const saved = try allocator.create(Page);
    defer allocator.destroy(saved);

    const pg = try self.getMutablePage(leaf_id);
    defer self.cache.unpinPage(leaf_id);

    const count = pg.header.key_count;
    const slots = slotsFromConstPage(pg);

    // Collect the page's entries with the new one in key order. An entry with the same key is
    // the old value of an update and is replaced, not kept.
    var total: usize = 0;
    var data_off: usize = 0;
    var placed = false;
    for (0..count) |i| {
        const k = page.getKeyAt(pg, slots[i]);
        const order = compareKeys(key, k);
        if (order == .eq) continue;
        if (!placed and order == .lt) {
            try appendSplitEntry(data_buf, key_ranges, val_ranges, &total, &data_off, key, value);
            placed = true;
        }
        try appendSplitEntry(data_buf, key_ranges, val_ranges, &total, &data_off, k, page.getValueAt(pg, slots[i]));
    }
    if (!placed) try appendSplitEntry(data_buf, key_ranges, val_ranges, &total, &data_off, key, value);

    const SLOT_COST: usize = @sizeOf(SlotEntry);
    var total_bytes: usize = 0;
    for (0..total) |i| {
        total_bytes += SLOT_COST + key_ranges[i].len + val_ranges[i].len;
    }
    var mid: usize = total / 2;
    var left_bytes: usize = 0;
    for (0..total) |i| {
        const cost = SLOT_COST + key_ranges[i].len + val_ranges[i].len;
        if (left_bytes + cost > total_bytes / 2 and i > 0) {
            mid = i;
            break;
        }
        left_bytes += cost;
    }
    var left_check: usize = 0;
    for (0..mid) |i| left_check += SLOT_COST + key_ranges[i].len + val_ranges[i].len;
    var right_check: usize = 0;
    for (mid..total) |i| right_check += SLOT_COST + key_ranges[i].len + val_ranges[i].len;
    if (left_check > page.BODY_SIZE or right_check > page.BODY_SIZE) {
        std.debug.print(
            "btree: splitLeaf cannot find a valid split: total={d} mid={d} left_bytes={d} right_bytes={d} BODY_SIZE={d}\n",
            .{ total, mid, left_check, right_check, page.BODY_SIZE },
        );
        return BTreeError.Corrupted;
    }

    // `insert` refuses long keys, but a page written before that limit may hold one. Refuse to
    // promote it here, before either page changes, rather than after the leaf is rewritten.
    const median_len = key_ranges[mid].len;
    if (median_len > btree.MAX_KEY_LEN) return BTreeError.KeyTooLarge;
    var median_buf: [btree.MAX_KEY_LEN]u8 = undefined;
    @memcpy(median_buf[0..median_len], data_buf[key_ranges[mid].off..][0..median_len]);

    const old_right_sibling = pg.header.right_sibling;

    const right_id = try self.free_list.allocPage();
    if (right_id == leaf_id) {
        std.debug.print("btree.splitLeaf ALIAS: free_list.allocPage returned the same page being split! leaf_id={d} right_id={d}\n", .{ leaf_id, right_id });
        return BTreeError.Corrupted;
    }
    const right_pg = try self.getMutablePage(right_id);
    defer self.cache.unpinPage(right_id);
    if (@intFromPtr(right_pg) == @intFromPtr(pg)) {
        std.debug.print("btree.splitLeaf POINTER ALIAS: getMutablePage returned same pointer for different ids leaf_id={d} right_id={d}\n", .{ leaf_id, right_id });
        return BTreeError.Corrupted;
    }

    // From here on a failure, including the parent running out of cache frames, must put the
    // leaf back as it was and release the right page. Otherwise the right half sits in the
    // sibling chain but not in the parent, and a retry hides those keys from search.
    saved.* = pg.*;
    errdefer rollbackSplit(self, pg, saved, right_id);

    page.initLeaf(right_pg, right_id);

    page.initLeaf(pg, leaf_id);
    pg.header.right_sibling = right_id;

    for (0..mid) |i| {
        const k = data_buf[key_ranges[i].off..][0..key_ranges[i].len];
        const v = data_buf[val_ranges[i].off..][0..val_ranges[i].len];
        try page.insertEntry(pg, k, v, @intCast(i));
    }

    for (mid..total) |i| {
        const k = data_buf[key_ranges[i].off..][0..key_ranges[i].len];
        const v = data_buf[val_ranges[i].off..][0..val_ranges[i].len];
        try page.insertEntry(right_pg, k, v, @intCast(i - mid));
    }

    right_pg.header.right_sibling = old_right_sibling;

    if (old_right_sibling == INVALID_PAGE) {
        updateRightmostCache(self, right_id, path);
    }

    try insertIntoParent(self, median_buf[0..median_len], leaf_id, right_id, path);
}

fn appendSplitEntry(
    data_buf: []u8,
    key_ranges: []Range,
    val_ranges: []Range,
    total: *usize,
    data_off: *usize,
    key: []const u8,
    value: []const u8,
) BTreeError!void {
    // Live entries of a sound page fit in one page; overlapping slots of a corrupt one may not.
    if (total.* >= key_ranges.len) return BTreeError.Corrupted;
    if (data_off.* + key.len + value.len > data_buf.len) return BTreeError.Corrupted;
    @memcpy(data_buf[data_off.*..][0..key.len], key);
    key_ranges[total.*] = .{ .off = data_off.*, .len = @intCast(key.len) };
    data_off.* += key.len;
    @memcpy(data_buf[data_off.*..][0..value.len], value);
    val_ranges[total.*] = .{ .off = data_off.*, .len = @intCast(value.len) };
    data_off.* += value.len;
    total.* += 1;
}

/// Undo a split whose parent update failed: the split page gets its old image back and the new
/// right page goes back to the free list. Both pages are pinned, so neither call can miss the
/// cache. A right page that cannot be freed is only leaked, which is harmless.
fn rollbackSplit(self: *BPlusTree, pg: *Page, saved: *const Page, right_id: PageId) void {
    pg.* = saved.*;
    self.free_list.freePage(right_id) catch |err| {
        std.log.scoped(.btree).warn("split rollback: leaking page {d}: {}", .{ right_id, err });
    };
    invalidateRightmostCache(self);
}

fn insertIntoParent(self: *BPlusTree, key: []const u8, left_pid: PageId, right_pid: PageId, path: *PathStack) BTreeError!void {
    const parent_id = path.pop() orelse {
        const new_root_id = try self.free_list.allocPage();
        const new_root = try self.getMutablePage(new_root_id);
        errdefer self.cache.unpinPage(new_root_id);
        page.initInternal(new_root, new_root_id);

        var pid_buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &pid_buf, left_pid, .little);
        try page.insertEntry(new_root, key, &pid_buf, 0);
        new_root.header.right_sibling = right_pid;

        self.cache.unpinPage(new_root_id);
        self.root_page = new_root_id;
        if (self.cached_rightmost_leaf != INVALID_PAGE) {
            var new_path = PathStack{};
            new_path.push(new_root_id);
            for (0..self.cached_rightmost_path.len) |i| {
                new_path.push(self.cached_rightmost_path.items[i]);
            }
            self.cached_rightmost_path = new_path;
        }
        return;
    };

    const parent = try self.getMutablePage(parent_id);
    const pos = self.findInsertPos(parent, key);

    var pid_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &pid_buf, left_pid, .little);

    page.insertEntry(parent, key, &pid_buf, pos) catch {
        self.cache.unpinPage(parent_id);
        try splitInternal(self, parent_id, key, left_pid, right_pid, path);
        return;
    };

    const parent_slots = slotsFromPage(parent);
    if (pos + 1 < parent.header.key_count) {
        const next_slot = parent_slots[pos + 1];
        std.mem.writeInt(u32, parent.body[next_slot.value_offset..][0..4], right_pid, .little);
    } else {
        parent.header.right_sibling = right_pid;
    }

    self.cache.unpinPage(parent_id);
}

fn splitInternal(self: *BPlusTree, node_id: PageId, new_key: []const u8, new_left: PageId, new_right: PageId, path: *PathStack) BTreeError!void {
    const allocator = self.cache.allocator;
    const data_buf = try allocator.alloc(u8, SPLIT_BUF_SIZE);
    defer allocator.free(data_buf);
    const key_ranges = try allocator.alloc(Range, MAX_ENTRIES_PER_PAGE);
    defer allocator.free(key_ranges);
    const child_ptrs = try allocator.alloc(PageId, MAX_ENTRIES_PER_PAGE);
    defer allocator.free(child_ptrs);
    const saved = try allocator.create(Page);
    defer allocator.destroy(saved);

    const pg = try self.getMutablePage(node_id);
    defer self.cache.unpinPage(node_id);

    const count = pg.header.key_count;
    const slots = slotsFromConstPage(pg);

    var data_off: usize = 0;
    var rightmost_child: PageId = pg.header.right_sibling;

    var insert_pos: usize = count;
    for (0..count) |i| {
        const slot = slots[i];
        const k = page.getKeyAt(pg, slot);
        if (compareKeys(new_key, k) == .lt) {
            insert_pos = i;
            break;
        }
    }

    const total: usize = @as(usize, count) + 1;
    for (0..total) |i| {
        if (i == insert_pos) {
            @memcpy(data_buf[data_off..][0..new_key.len], new_key);
            key_ranges[i] = .{ .off = data_off, .len = @intCast(new_key.len) };
            data_off += new_key.len;
            child_ptrs[i] = new_left;
        } else {
            const src: usize = if (i < insert_pos) i else i - 1;
            const slot = slots[src];
            const k = page.getKeyAt(pg, slot);
            const v = page.getValueAt(pg, slot);
            @memcpy(data_buf[data_off..][0..k.len], k);
            key_ranges[i] = .{ .off = data_off, .len = @intCast(k.len) };
            data_off += k.len;
            child_ptrs[i] = btree.readPageId(v);
        }
    }

    if (insert_pos + 1 < total) {
        child_ptrs[insert_pos + 1] = new_right;
    } else {
        rightmost_child = new_right;
    }

    const SLOT_COST_INT: usize = @sizeOf(SlotEntry);
    const VAL_COST_INT: usize = 4;
    var total_bytes: usize = 0;
    for (0..total) |i| {
        total_bytes += SLOT_COST_INT + key_ranges[i].len + VAL_COST_INT;
    }
    var mid: usize = total / 2;
    var left_bytes: usize = 0;
    for (0..total) |i| {
        const cost = SLOT_COST_INT + key_ranges[i].len + VAL_COST_INT;
        if (left_bytes + cost > total_bytes / 2 and i > 0) {
            mid = i;
            break;
        }
        left_bytes += cost;
    }
    if (mid == 0) mid = 1;
    if (mid >= total) mid = total - 1;

    var median_buf: [btree.MAX_KEY_LEN]u8 = undefined;
    const median_len = key_ranges[mid].len;
    if (median_len > median_buf.len) return BTreeError.KeyTooLarge;
    @memcpy(median_buf[0..median_len], data_buf[key_ranges[mid].off..][0..median_len]);

    const right_id = try self.free_list.allocPage();
    const right_pg = try self.getMutablePage(right_id);
    defer self.cache.unpinPage(right_id);

    // As in `splitLeaf`: a failure from here on, including in the parent, restores this node
    // and frees the right page, so the level below can roll back too.
    saved.* = pg.*;
    errdefer rollbackSplit(self, pg, saved, right_id);

    page.initInternal(right_pg, right_id);

    page.initInternal(pg, node_id);

    for (0..mid) |i| {
        const k = data_buf[key_ranges[i].off..][0..key_ranges[i].len];
        var buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &buf, child_ptrs[i], .little);
        try page.insertEntry(pg, k, &buf, @intCast(i));
    }
    pg.header.right_sibling = child_ptrs[mid];

    for (mid + 1..total) |i| {
        const k = data_buf[key_ranges[i].off..][0..key_ranges[i].len];
        var buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &buf, child_ptrs[i], .little);
        try page.insertEntry(right_pg, k, &buf, @intCast(i - mid - 1));
    }
    right_pg.header.right_sibling = rightmost_child;

    invalidateRightmostCache(self);

    try insertIntoParent(self, median_buf[0..median_len], node_id, right_id, path);
}

/// Replace `key` in a leaf where the new entry does not fit in the free space: rewrite the page
/// compacted when everything fits, otherwise split. The old entry stays on the page until the
/// rewrite or the split succeeds, so a failure keeps the old value.
fn compactAndInsert(self: *BPlusTree, leaf_id: PageId, key: []const u8, value: []const u8, path: *PathStack) !void {
    const allocator = self.cache.allocator;
    const data_buf = try allocator.alloc(u8, SPLIT_BUF_SIZE);
    defer allocator.free(data_buf);
    const key_ranges = try allocator.alloc(Range, MAX_ENTRIES_PER_PAGE);
    defer allocator.free(key_ranges);
    const val_ranges = try allocator.alloc(Range, MAX_ENTRIES_PER_PAGE);
    defer allocator.free(val_ranges);

    const pg = try self.getMutablePage(leaf_id);
    var pinned = true;
    defer if (pinned) self.cache.unpinPage(leaf_id);

    const count = pg.header.key_count;
    const slots = slotsFromConstPage(pg);

    var total: usize = 0;
    var data_off: usize = 0;
    var placed = false;
    for (0..count) |i| {
        const k = page.getKeyAt(pg, slots[i]);
        const order = compareKeys(key, k);
        if (order == .eq) continue;
        if (!placed and order == .lt) {
            try appendSplitEntry(data_buf, key_ranges, val_ranges, &total, &data_off, key, value);
            placed = true;
        }
        try appendSplitEntry(data_buf, key_ranges, val_ranges, &total, &data_off, k, page.getValueAt(pg, slots[i]));
    }
    if (!placed) try appendSplitEntry(data_buf, key_ranges, val_ranges, &total, &data_off, key, value);

    if (total * @sizeOf(SlotEntry) + data_off > page.BODY_SIZE) {
        pinned = false;
        self.cache.unpinPage(leaf_id);
        try splitLeaf(self, leaf_id, key, value, path);
        return;
    }

    const old_sibling = pg.header.right_sibling;
    page.initLeaf(pg, leaf_id);
    pg.header.right_sibling = old_sibling;

    // Everything was measured to fit, so none of these inserts can fail.
    for (0..total) |i| {
        const k = data_buf[key_ranges[i].off..][0..key_ranges[i].len];
        const v = data_buf[val_ranges[i].off..][0..val_ranges[i].len];
        page.insertEntry(pg, k, v, @intCast(i)) catch unreachable;
    }
}

const page_cache = @import("../page_cache.zig");
const freelist = @import("../freelist.zig");

fn createTempFile(name: []const u8) !std.Io.File {
    return std.Io.Dir.cwd().createFile(std.testing.io, name, .{
        .read = true,
        .truncate = true,
    });
}

test "sequential inserts cause splits" {
    const path = "/tmp/test_btree_splits.db";
    const file = try createTempFile(path);
    defer file.close(std.testing.io);
    defer std.Io.Dir.cwd().deleteFile(std.testing.io, path) catch {};

    var cache = try page_cache.PageCache.init(std.testing.io, std.testing.allocator, file, 64);
    defer cache.deinit();
    var fl = freelist.FreeList.init(std.testing.io, &cache, INVALID_PAGE);

    var tree = BPlusTree.init(std.testing.io, &cache, &fl, INVALID_PAGE);

    var buf: [32]u8 = undefined;
    const count: usize = 200;
    for (0..count) |i| {
        const key_slice = std.fmt.bufPrint(&buf, "key_{d:0>6}", .{i}) catch unreachable;
        try tree.insert(key_slice, "value");
    }

    var sb: [page.PAGE_SIZE]u8 = undefined;
    for (0..count) |i| {
        const key_slice = std.fmt.bufPrint(&buf, "key_{d:0>6}", .{i}) catch unreachable;
        const v = try tree.search(key_slice, &sb);
        try std.testing.expect(v != null);
        try std.testing.expectEqualSlices(u8, "value", v.?);
    }
}

test "stress: phase-9 shape — iter one tree while inserting into another (shared cache)" {
    const path = "/tmp/test_btree_stress_phase9.db";
    const file = try createTempFile(path);
    defer file.close(std.testing.io);
    defer std.Io.Dir.cwd().deleteFile(std.testing.io, path) catch {};

    var cache = try page_cache.PageCache.init(std.testing.io, std.testing.allocator, file, 1024);
    defer cache.deinit();
    var fl = freelist.FreeList.init(std.testing.io, &cache, INVALID_PAGE);

    const journal_path = "/tmp/test_btree_stress_phase9.journal";
    const journal = try createTempFile(journal_path);
    defer journal.close(std.testing.io);
    defer std.Io.Dir.cwd().deleteFile(std.testing.io, journal_path) catch {};
    const header_page: [page.PAGE_SIZE]u8 = @splat(0);

    var existing_tree = BPlusTree.init(std.testing.io, &cache, &fl, INVALID_PAGE);
    var slug_tree = BPlusTree.init(std.testing.io, &cache, &fl, INVALID_PAGE);

    const N: u32 = 150_000;

    {
        var key_buf: [8]u8 = undefined;
        var val_buf: [16]u8 = undefined;
        for (&val_buf) |*b| b.* = 'x';
        var i: u32 = 0;
        while (i < N) : (i += 1) {
            std.mem.writeInt(u64, &key_buf, i + 1, .big);
            try existing_tree.insert(&key_buf, &val_buf);
            if (cache.dirtyPressureHigh()) try cache.checkpoint(journal, &header_page);
        }
    }

    var prng = std.Random.DefaultPrng.init(0xC0FFEE);
    const r = prng.random();
    var key_buf: [256]u8 = undefined;
    var val_buf: [8]u8 = undefined;

    const min_key = std.mem.toBytes(@as(u64, 0));
    var iter = try existing_tree.rangeScan(&min_key, null);
    defer iter.deinit();
    var i: u32 = 0;
    while (try iter.next()) |entry| {
        _ = entry;
        const depth = 1 + r.intRangeLessThan(u32, 0, 4);
        var pos: usize = 0;
        @memcpy(key_buf[pos..][0..3], "top");
        pos += 3;
        var d: u32 = 0;
        while (d < depth) : (d += 1) {
            key_buf[pos] = '/';
            pos += 1;
            const seg_len = 3 + r.intRangeLessThan(u32, 0, 10);
            var s: u32 = 0;
            while (s < seg_len) : (s += 1) {
                key_buf[pos] = 'a' + @as(u8, @intCast(r.intRangeLessThan(u32, 0, 26)));
                pos += 1;
            }
        }
        const suffix = std.fmt.bufPrint(key_buf[pos..], "_{d}", .{i}) catch unreachable;
        pos += suffix.len;

        std.mem.writeInt(u64, &val_buf, i, .big);
        try slug_tree.insert(key_buf[0..pos], &val_buf);
        if (cache.dirtyPressureHigh()) try cache.checkpoint(journal, &header_page);
        i += 1;
    }

    try std.testing.expect(slug_tree.entry_count == N);
}

test "stress: 150k inserts of variable-length slug-path-shaped keys" {
    const path = "/tmp/test_btree_stress_slug.db";
    const file = try createTempFile(path);
    defer file.close(std.testing.io);
    defer std.Io.Dir.cwd().deleteFile(std.testing.io, path) catch {};

    var cache = try page_cache.PageCache.init(std.testing.io, std.testing.allocator, file, 1024);
    defer cache.deinit();
    var fl = freelist.FreeList.init(std.testing.io, &cache, INVALID_PAGE);
    var tree = BPlusTree.init(std.testing.io, &cache, &fl, INVALID_PAGE);

    var prng = std.Random.DefaultPrng.init(0xC0FFEE);
    const r = prng.random();
    const N: u32 = 150_000;

    var key_buf: [256]u8 = undefined;
    var val_buf: [8]u8 = undefined;

    var i: u32 = 0;
    while (i < N) : (i += 1) {
        const depth = 1 + r.intRangeLessThan(u32, 0, 4);
        var pos: usize = 0;
        @memcpy(key_buf[pos..][0..3], "top");
        pos += 3;
        var d: u32 = 0;
        while (d < depth) : (d += 1) {
            key_buf[pos] = '/';
            pos += 1;
            const seg_len = 3 + r.intRangeLessThan(u32, 0, 10);
            var s: u32 = 0;
            while (s < seg_len) : (s += 1) {
                key_buf[pos] = 'a' + @as(u8, @intCast(r.intRangeLessThan(u32, 0, 26)));
                pos += 1;
            }
        }
        const suffix = std.fmt.bufPrint(key_buf[pos..], "_{d}", .{i}) catch unreachable;
        pos += suffix.len;

        std.mem.writeInt(u64, &val_buf, i, .big);
        try tree.insert(key_buf[0..pos], &val_buf);
    }

    try std.testing.expect(tree.entry_count == N);
}

fn openTestTree(tmp: *std.testing.TmpDir, cache: *page_cache.PageCache, fl: *freelist.FreeList, frames: usize) !std.Io.File {
    const file = try tmp.dir.createFile(std.testing.io, "tree.db", .{ .read = true });
    errdefer file.close(std.testing.io);
    try file.setLength(std.testing.io, page.PAGE_SIZE);
    cache.* = try page_cache.PageCache.init(std.testing.io, std.testing.allocator, file, frames);
    fl.* = freelist.FreeList.init(std.testing.io, cache, INVALID_PAGE);
    return file;
}

fn longTestKey(buffer: *[300]u8, i: u32) []const u8 {
    @memset(buffer, 'k');
    std.mem.writeInt(u32, buffer[296..300], i, .big);
    return buffer[0..300];
}

test "insert refuses a key over MAX_KEY_LEN before changing the tree" {
    // Goal: a key the split cannot promote must be refused up front, never half-inserted.
    // Method: insert enough 300-byte keys to force splits and check that each is refused and
    // that the short keys already in the tree stay searchable and counted.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var cache: page_cache.PageCache = undefined;
    var fl: freelist.FreeList = undefined;
    const file = try openTestTree(&tmp, &cache, &fl, 1024);
    defer file.close(std.testing.io);
    defer cache.deinit();
    var tree = BPlusTree.init(std.testing.io, &cache, &fl, INVALID_PAGE);

    try tree.insert("a", "1");
    try tree.insert("z", "2");
    var buffer: [300]u8 = undefined;
    for (0..200) |i| {
        try std.testing.expectError(error.KeyTooLarge, tree.insert(longTestKey(&buffer, @intCast(i)), "v"));
    }
    var value_buffer: [16]u8 = undefined;
    try std.testing.expectEqualSlices(u8, "1", (try tree.search("a", &value_buffer)).?);
    try std.testing.expectEqualSlices(u8, "2", (try tree.search("z", &value_buffer)).?);
    try std.testing.expectEqual(@as(u64, 2), tree.entry_count);
}

test "a split that would promote a legacy key over MAX_KEY_LEN fails before rewriting the leaf" {
    // Goal: a leaf written before the key limit existed must survive a split that cannot
    // promote its median. Method: fill a leaf with 300-byte keys directly through the page API,
    // insert a short key with a value too large for the space left, which forces a split, and
    // check every original key is still found.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var cache: page_cache.PageCache = undefined;
    var fl: freelist.FreeList = undefined;
    const file = try openTestTree(&tmp, &cache, &fl, 1024);
    defer file.close(std.testing.io);
    defer cache.deinit();

    const leaf_id = try fl.allocPage();
    var buffer: [300]u8 = undefined;
    var planted: u32 = 0;
    {
        const pg = try cache.getPageMut(leaf_id);
        defer cache.unpinPage(leaf_id);
        page.initLeaf(pg, leaf_id);
        while (page.insertEntry(pg, longTestKey(&buffer, planted), "v", planted)) |_| {
            planted += 1;
        } else |_| {}
    }
    var tree = BPlusTree.init(std.testing.io, &cache, &fl, leaf_id);
    tree.entry_count = planted;

    const value: [400]u8 = @splat('v');
    try std.testing.expectError(error.KeyTooLarge, tree.insert("a", &value));
    var value_buffer: [16]u8 = undefined;
    for (0..planted) |i| {
        try std.testing.expect((try tree.search(longTestKey(&buffer, @intCast(i)), &value_buffer)) != null);
    }
    try std.testing.expectEqual(leaf_id, tree.root_page);
}

test "an update with a value the tree cannot hold is refused and keeps the old value" {
    // Goal: a failed update must leave the old value in place and say why it failed.
    // Method: put a short value between two large neighbours, try to replace it with a value
    // over MAX_VALUE_LEN, then replace it with one at the limit, which must succeed.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var cache: page_cache.PageCache = undefined;
    var fl: freelist.FreeList = undefined;
    const file = try openTestTree(&tmp, &cache, &fl, 1024);
    defer file.close(std.testing.io);
    defer cache.deinit();
    var tree = BPlusTree.init(std.testing.io, &cache, &fl, INVALID_PAGE);

    const large: [5000]u8 = @splat('l');
    try tree.insert("a", &large);
    try tree.insert("b", "old");
    try tree.insert("c", &large);

    const huge: [16000]u8 = @splat('h');
    try std.testing.expectError(error.ValueTooLarge, tree.insert("b", &huge));
    var value_buffer: [page.PAGE_SIZE]u8 = undefined;
    try std.testing.expectEqualSlices(u8, "old", (try tree.search("b", &value_buffer)).?);
    try std.testing.expectEqual(@as(u64, 3), tree.entry_count);

    try tree.insert("b", huge[0..btree.MAX_VALUE_LEN]);
    try std.testing.expectEqual(@as(usize, btree.MAX_VALUE_LEN), (try tree.search("b", &value_buffer)).?.len);
    try std.testing.expectEqual(@as(u64, 3), tree.entry_count);
}

fn splitTestKey(base: u64, suffix: u8) [9]u8 {
    var key: [9]u8 = undefined;
    std.mem.writeInt(u64, key[0..8], base, .big);
    key[8] = suffix;
    return key;
}

test "CacheFull while the parent takes a split rolls the split back, for an insert and an update" {
    // Goal: a split that cannot reach its parent must leave the tree exactly as it was, so no
    // key becomes unreachable and an update keeps its old value. Method: build a two-level tree,
    // fill a leaf that shares a cache shard with the root, checkpoint, and reopen the file with
    // one frame per shard. Splitting that leaf then dirties the shard's only frame, so fetching
    // the root for the separator fails with CacheFull after the leaf was rewritten.
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "tree.db", .{ .read = true });
    defer file.close(io);
    try file.setLength(io, page.PAGE_SIZE);
    const journal = try tmp.dir.createFile(io, "checkpoint.journal", .{ .read = true });
    defer journal.close(io);
    const header_page: [page.PAGE_SIZE]u8 = @splat(0);
    const value: [200]u8 = @splat('v');
    const base_count: u64 = 10_000;

    var root: PageId = INVALID_PAGE;
    var target_low: u64 = base_count;
    var suffixes: u8 = 0;
    var entries: u64 = 0;
    {
        var cache = try page_cache.PageCache.init(io, std.testing.allocator, file, 1024);
        defer cache.deinit();
        var fl = freelist.FreeList.init(io, &cache, INVALID_PAGE);
        var tree = BPlusTree.init(io, &cache, &fl, INVALID_PAGE);
        for (0..base_count) |i| try tree.insert(&splitTestKey(i, 0), &value);
        root = tree.root_page;

        var target: PageId = INVALID_PAGE;
        for (0..base_count) |i| {
            const leaf = try tree.findLeaf(&splitTestKey(i, 0));
            if (leaf % page_cache.NUM_SHARDS == root % page_cache.NUM_SHARDS) {
                target = leaf;
                target_low = i;
                break;
            }
        }
        try std.testing.expect(target != INVALID_PAGE);
        try std.testing.expect(target != root);

        for (1..255) |suffix| {
            const pg = try cache.getPage(target);
            const free = page.freeSpace(pg);
            cache.unpinPage(target);
            if (free < @sizeOf(SlotEntry) + 9 + value.len) break;
            try tree.insert(&splitTestKey(target_low, @intCast(suffix)), &value);
            suffixes = @intCast(suffix);
        }
        while (cache.page_count % page_cache.NUM_SHARDS == root % page_cache.NUM_SHARDS) {
            _ = try cache.allocatePage();
        }
        entries = tree.entry_count;
        try cache.checkpoint(journal, &header_page);
    }

    var cache = try page_cache.PageCache.init(io, std.testing.allocator, file, page_cache.NUM_SHARDS);
    defer cache.deinit();
    var fl = freelist.FreeList.init(io, &cache, INVALID_PAGE);
    var tree = BPlusTree.init(io, &cache, &fl, root);
    tree.entry_count = entries;

    const larger: [1000]u8 = @splat('u');
    try std.testing.expectError(error.CacheFull, tree.insert(&splitTestKey(target_low, 0), &larger));
    try cache.checkpoint(journal, &header_page);
    try std.testing.expectError(error.CacheFull, tree.insert(&splitTestKey(target_low, 255), &value));
    try cache.checkpoint(journal, &header_page);

    try std.testing.expectEqual(entries, tree.entry_count);
    var value_buffer: [page.PAGE_SIZE]u8 = undefined;
    for (0..base_count) |i| {
        const found = (try tree.search(&splitTestKey(i, 0), &value_buffer)) orelse return error.TestKeyMissing;
        try std.testing.expectEqualSlices(u8, &value, found);
    }
    for (1..@as(usize, suffixes) + 1) |suffix| {
        try std.testing.expect((try tree.search(&splitTestKey(target_low, @intCast(suffix)), &value_buffer)) != null);
    }
    try std.testing.expect((try tree.search(&splitTestKey(target_low, 255), &value_buffer)) == null);
}
