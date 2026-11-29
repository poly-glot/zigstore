# Changelog

Notable changes per release. Versions follow semver as described in the README; a tag is
never moved.

## 4.0.1

No public API, on-disk, WAL or wire format change.

Operators: a cache configured larger than the process's memory limit used to fail at start-up,
when every frame was filled. It now starts and is killed by the kernel once enough frames have
been read to cross the limit, so size the cache against the limit rather than relying on the
start-up failure. Resident memory rising while the cache warms is expected.

### Fixed

- **Page cache frames no longer carry a page of padding.** A frame was 20,480 bytes for a
  16,384-byte page, because 40 bytes of bookkeeping sat in the same page-aligned struct as
  the page image. The bookkeeping is now a dense array and the images live in one reserved
  region, so a full 256 MB cache is resident at 258 MiB instead of 321 MiB.
- **The page cache and the reactor buffer pools are reserved, not committed.** Both came from
  `Allocator.alloc`, which in Debug and ReleaseSafe fills new memory and so made all of it
  resident at start-up: 320 MiB for a 256 MB cache and 80 MiB per reactor. They are now
  private anonymous mappings that cost resident memory only where they are touched: 1 MiB
  for a freshly opened 256 MB cache and 0.3 MiB for an idle reactor. Where the kernel has
  transparent huge pages set to `always`, a filling cache commits a huge page at a time, so
  it can run ahead of what it holds until it is full; the buffer pools opt out of huge pages.
- **A released connection buffer gives its pages back to the kernel.** Release used to zero
  all 320 KiB of the pair in place; it now drops the pages (they read as zeroes when next
  touched) and falls back to zeroing where the kernel refuses, so a reactor's resident
  memory follows its open connections.
