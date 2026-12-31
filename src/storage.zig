const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
const maybe = stdx.maybe;
const log = std.log.scoped(.storage);

const vsr = @import("vsr.zig");
const stdx = vsr.stdx;
const constants = vsr.constants;
const Tracer = vsr.trace.Tracer;

pub fn StorageType(comptime IO: type) type {
    return struct {
        const Storage = @This();

        /// See usage in Journal.write_sectors() for details.
        pub const synchronicity: enum {
            always_synchronous,
            always_asynchronous,
        } = .always_asynchronous;

        pub const Read = struct {
            completion: IO.Completion,
            callback: *const fn (read: *Storage.Read) void,

            /// The buffer to read into, re-sliced and re-assigned
            /// as we go, e.g. after partial reads.
            buffer: []u8,

            /// The position into the file descriptor from where
            /// we should read, also adjusted as we go.
            offset: u64,

            /// The maximum amount of bytes to read per syscall. We use this to subdivide
            /// troublesome reads into smaller reads to work around latent sector errors (LSEs).
            target_max: u64,

            zone: vsr.Zone,
            start: ?stdx.Instant,

            /// Returns a target slice into `buffer` to read into, capped by `target_max`.
            /// If the previous read was a partial read of physical sectors (e.g. 512 bytes) less
            /// than our logical sector size (e.g. 4 KiB), so that the remainder of the buffer is
            /// no longer aligned to a logical sector, then we further cap the slice to get back
            /// onto a logical sector boundary.
            fn target(read: *Read) []u8 {
                // A worked example of a partial read that leaves the rest of the buffer unaligned:
                // This could happen for non-Advanced Format disks with a physical
                // sector of 512 bytes.
                //
                // We want to read 8 KiB:
                //     buffer.ptr = 0
                //     buffer.len = 8192
                // ... and then experience a partial read of only 512 bytes:
                //     buffer.ptr = 512
                //     buffer.len = 7680
                //
                // We can now see that `buffer.len` is no longer a sector multiple of 4 KiB and
                // further that we have 3584 bytes left of the partial sector read.
                // If we subtract this amount from our logical sector size of 4 KiB we get
                // 512 bytes, which is the alignment error that we need to subtract from
                // `target_max` to get back onto the boundary.
                var max = read.target_max;

                const partial_sector_read_remainder = read.buffer.len % constants.sector_size;
                if (partial_sector_read_remainder != 0) {
                    // TODO log.debug() because this is interesting,
                    // and to ensure fuzz test coverage.
                    const partial_sector_read =
                        constants.sector_size -
                        partial_sector_read_remainder;
                    max -= partial_sector_read;
                }

                return read.buffer[0..@min(read.buffer.len, max)];
            }
        };

        pub const Write = struct {
            completion: IO.Completion,
            callback: *const fn (write: *Storage.Write) void,
            buffer: []const u8,
            offset: u64,

            zone: vsr.Zone,
            start: ?stdx.Instant,
        };

        pub const Flush = struct {
            completion: IO.Completion,
            callback: *const fn (write: *Storage.Flush) void,
            writes_completed: u64,
        };

        pub const NextTick = IO.Completion;

        pub const NextTickSource = IO.NextTickSource;

        io: *IO,
        tracer: *Tracer,
        dir_fd: IO.fd_t,
        fd: IO.fd_t,
        purpose: IO.OpenDataFilePurpose,
        durable: struct {
            writes_completed: u64 = 0,
            writes_persisted: u64 = 0,
        },

        pub fn init(io: *IO, tracer: *Tracer, options: struct {
            path: []const u8,
            size_min: u64,
            purpose: IO.OpenDataFilePurpose,
            direct_io: IO.DirectIO,
        }) !Storage {
            // TODO Resolve the parent directory properly in the presence of .. and symlinks.
            // TODO Handle physical volumes where there is no directory to fsync.
            const dirname = std.fs.path.dirname(options.path) orelse ".";
            const basename = std.fs.path.basename(options.path);

            const dir_fd = try io.open_dir(dirname);
            errdefer stdx.posix.close(dir_fd);

            const fd = try io.open_data_file(
                dir_fd,
                basename,
                options.size_min,
                options.purpose,
                options.direct_io,
            );
            errdefer stdx.posix.close(fd);

            return .{
                .io = io,
                .tracer = tracer,
                .dir_fd = dir_fd,
                .fd = fd,
                .purpose = options.purpose,
                .durable = .{},
            };
        }

        pub fn deinit(storage: *Storage) void {
            assert(storage.fd != IO.INVALID_FILE);
            assert(storage.dir_fd != IO.INVALID_FILE);
            assert(storage.completed_writes_flushed());

            stdx.posix.close(storage.fd);
            storage.fd = IO.INVALID_FILE;

            stdx.posix.close(storage.dir_fd);
            storage.dir_fd = IO.INVALID_FILE;
        }

        /// Whether every completed write is flushed. Does not take in-flight writes into account.
        /// Callers that want a full write barrier must also ensure there are no in-flight writes.
        pub fn completed_writes_flushed(storage: *const Storage) bool {
            assert(storage.durable.writes_persisted <= storage.durable.writes_completed);
            if (IO.dsync_all) {
                assert(builtin.os.tag == .windows or builtin.os.tag == .linux);
                assert(storage.durable.writes_completed == 0);
            }
            return storage.durable.writes_completed == storage.durable.writes_persisted;
        }

        fn write_flush_needed(storage: *const Storage, zone: vsr.Zone) bool {
            if (IO.dsync_all) return false;
            if (storage.purpose == .format) return true;
            assert(zone.dsync() or zone == .grid);
            return !zone.dsync();
        }

        pub fn run(storage: *Storage) void {
            storage.io.run() catch |err| {
                log.warn("tick: {}", .{err});
                std.debug.panic("io.tick(): {}", .{err});
            };
        }

        pub fn on_next_tick(
            storage: *Storage,
            source: NextTickSource,
            callback: *const fn (*Storage.NextTick) void,
            next_tick: *Storage.NextTick,
        ) void {
            // Do a bit of pointer trickery to keep the grid on_next_tick interface the same for
            // now.
            storage.io.next_tick(
                *anyopaque,
                @constCast(callback),
                struct {
                    fn adapter(
                        ctx: *anyopaque,
                        completion: *IO.Completion,
                        _: IO.NextTickResult,
                    ) void {
                        const callback_original: *const fn (*NextTick) void =
                            @ptrCast(@alignCast(ctx));
                        callback_original(completion);
                    }
                }.adapter,
                next_tick,
                source,
            );
        }

        pub fn reset_next_tick_lsm(storage: *Storage) void {
            storage.io.reset_next_tick(.lsm);
        }

        pub fn read_sectors(
            self: *Storage,
            callback: *const fn (read: *Storage.Read) void,
            read: *Storage.Read,
            buffer: []u8,
            zone: vsr.Zone,
            offset_in_zone: u64,
        ) void {
            zone.verify_iop(buffer, offset_in_zone);
            assert(zone != .grid_padding);

            const offset_in_storage = zone.offset(offset_in_zone);
            read.* = .{
                .completion = undefined,
                .callback = callback,
                .buffer = buffer,
                .offset = offset_in_storage,
                .target_max = buffer.len,
                .zone = zone,
                .start = self.tracer.time.monotonic(),
            };

            self.start_read(read, null);
            assert(read.target().len > 0);
        }

        fn start_read(self: *Storage, read: *Storage.Read, bytes_read: ?usize) void {
            // A partial read can leave `offset` unaligned (see `target()`), but the end stays put.
            assert((read.offset + read.buffer.len) % constants.sector_size == 0);
            maybe(bytes_read == 0); // Retrying erroneous read; same offset with smaller window.

            const bytes = bytes_read orelse 0;
            assert(bytes <= read.target().len);

            read.offset += bytes;
            read.buffer = read.buffer[bytes..];

            const target = read.target();
            if (target.len == 0) {
                // Resolving the read inline means start_read() must not have been called from
                // read_sectors(). If it was, this is a synchronous callback resolution and should
                // be reported.
                assert(bytes_read != null);

                self.tracer.timing(
                    .{ .storage_read = .{ .zone = read.zone } },
                    read.start.?.until(self.tracer.time.monotonic()),
                );

                read.callback(read);
                return;
            }

            self.assert_bounds(target, read.offset);
            self.io.read(
                *Storage,
                self,
                on_read,
                &read.completion,
                self.fd,
                target,
                read.offset,
            );
        }

        fn on_read(self: *Storage, completion: *IO.Completion, result: IO.ReadError!usize) void {
            const read: *Storage.Read = @fieldParentPtr("completion", completion);

            const bytes_read = result catch |err| switch (err) {
                error.InputOutput => {
                    // The disk was unable to read some sectors (an internal CRC or
                    // hardware failure): We may also have already experienced a partial
                    // unaligned read, reading less physical sectors than the logical sector size,
                    // so we cannot expect `target.len` to be an exact logical sector multiple.
                    const target = read.target();
                    if (target.len > constants.sector_size) {
                        // We tried to read more than a logical sector and failed.
                        log.warn("latent sector error: offset={}, subdividing read...", .{
                            read.offset,
                        });

                        // Divide the buffer in half and try to read each half separately:
                        // This creates a recursive binary search for the sector(s)
                        // causing the error. This is considerably slower than doing a single
                        // bulk read and by now we might also have experienced the disk's
                        // read retry timeout (in seconds). TODO Our docs must instruct on why
                        // and how to reduce disk firmware timeouts.

                        // These lines both implement ceiling division e.g.
                        // `((3 - 1) / 2) + 1 == 2` and require that the numerator
                        // is always greater than zero:
                        assert(target.len > 0);
                        const target_sectors = @divFloor(target.len - 1, constants.sector_size) + 1;
                        assert(target_sectors > 0);
                        read.target_max =
                            (@divFloor(target_sectors - 1, 2) + 1) * constants.sector_size;
                        assert(read.target_max >= constants.sector_size);

                        // Pass 0 for `bytes_read` to retry the read with smaller `target_max`:
                        self.start_read(read, 0);
                        return;
                    } else {
                        // We tried to read at (or less than) logical sector granularity and failed.
                        log.warn("latent sector error: offset={}, zeroing sector...", .{
                            read.offset,
                        });

                        // Zero this logical sector which can't be read:
                        // We will treat these EIO errors the same as a checksum failure.
                        // TODO This could be an interesting avenue to explore further, whether
                        // temporary or permanent EIO errors should be conflated
                        // with checksum failures.
                        assert(target.len > 0);
                        @memset(target, 0);

                        // We could set `read.target_max` to `vsr.sector_ceil(read.buffer.len)` here
                        // in order to restart our pseudo-binary search on the rest of the sectors
                        // to be read, optimistically assuming that this is the last failing sector.
                        // However, data corruption that causes EIO errors often has spatial
                        // locality. Therefore, restarting our pseudo-binary search here might give
                        // us abysmal performance in the (not uncommon) case of many successive
                        // failing sectors.
                        self.start_read(read, target.len);
                        return;
                    }
                },

                error.WouldBlock,
                error.NotOpenForReading,
                error.ConnectionResetByPeer,
                error.Alignment,
                error.IsDir,
                error.SystemResources,
                error.Unseekable,
                error.ConnectionTimedOut,
                error.Unexpected,
                => {
                    log.err(
                        "impossible read: offset={} buffer.len={} error={s}",
                        .{ read.offset, read.buffer.len, @errorName(err) },
                    );
                    @panic("impossible read");
                },
            };

            // We tried to read more than there really is available to read.
            // In other words, we thought we could read beyond the end of the file descriptor.
            //
            // Some possible causes:
            // - The data file inode `size` was truncated or corrupted.
            // - We are reading the last grid block in the data file, (block_size bytes), but the
            //   block in question is smaller (e.g. only 1 sector).
            // - Another replica requested a block, but we are lagging far behind, and the block
            //   address requested is beyond the end of our data file.
            if (bytes_read == 0) {
                const target = read.target();
                @memset(target, 0);
                self.start_read(read, target.len);
                return;
            }

            // If our target was limited to a single sector, perhaps because of a latent sector
            // error, then increase `target_max` according to AIMD now that we have read
            // successfully and hopefully cleared the faulty zone.
            // We assume that `target_max` may exceed `read.buffer.len` at any time.
            if (read.target_max == constants.sector_size) {
                // TODO Add log.debug because this is interesting.
                read.target_max += constants.sector_size;
            }

            self.start_read(read, bytes_read);
        }

        pub fn write_sectors(
            self: *Storage,
            callback: *const fn (write: *Storage.Write) void,
            write: *Storage.Write,
            buffer: []const u8,
            zone: vsr.Zone,
            offset_in_zone: u64,
        ) void {
            zone.verify_iop(buffer, offset_in_zone);
            assert(zone != .grid_padding); // Padding is never touched.

            const offset_in_storage = zone.offset(offset_in_zone);
            write.* = .{
                .completion = undefined,
                .callback = callback,
                .buffer = buffer,
                .offset = offset_in_storage,
                .zone = zone,
                .start = self.tracer.time.monotonic(),
            };

            self.start_write(write);
            // Assert that the callback is called asynchronously.
            assert(write.buffer.len > 0);
        }

        fn start_write(self: *Storage, write: *Storage.Write) void {
            assert(write.offset % constants.sector_size == 0);
            self.assert_bounds(write.buffer, write.offset);

            const dsync = if (self.purpose == .format) false else write.zone.dsync();
            if (!dsync and self.purpose != .format) assert(write.zone == .grid);

            self.io.write(
                *Storage,
                self,
                on_write,
                &write.completion,
                self.fd,
                write.buffer,
                write.offset,
                .{ .dsync = dsync },
            );
        }

        fn on_write(self: *Storage, completion: *IO.Completion, result: IO.WriteError!usize) void {
            const write: *Storage.Write = @fieldParentPtr("completion", completion);

            const bytes_written = result catch |err| switch (err) {
                // We assume that the disk will attempt to reallocate a spare sector for any LSE.
                // TODO What if we receive a temporary EIO error because of a faulty cable?
                error.InputOutput => @panic("latent sector error: no spare sectors to reallocate"),
                // TODO: It seems like it might be possible for some filesystems to return ETIMEDOUT
                // here. Consider handling this without panicking.
                error.NoSpaceLeft => {
                    // NB: Intentionally crash on physical space exhaustion.
                    // Low space condition is handled logically, via `--limit-storage` argument.
                    vsr.fatal(
                        .no_space_left,
                        "write failed: no space left on device (offset={} size={})",
                        .{ write.offset, write.buffer.len },
                    );
                },
                else => {
                    log.err(
                        "impossible write: offset={} buffer.len={} error={s}",
                        .{ write.offset, write.buffer.len, @errorName(err) },
                    );
                    @panic("impossible write");
                },
            };

            if (bytes_written == 0) {
                // This should never happen if the kernel and filesystem are well behaved.
                // However, block devices are known to exhibit this behavior in the wild.
                // TODO: Consider retrying with a timeout if this panic proves problematic, and be
                // careful to avoid logging in a busy loop. Perhaps a better approach might be to
                // return wrote = null here and let the protocol retry at a higher layer where
                // there is more context available to decide on how important this is or whether
                // to cancel.
                @panic("write operation returned 0 bytes written");
            }

            write.offset += bytes_written;
            write.buffer = write.buffer[bytes_written..];

            if (write.buffer.len == 0) {
                self.tracer.timing(
                    .{ .storage_write = .{ .zone = write.zone } },
                    write.start.?.until(self.tracer.time.monotonic()),
                );

                self.durable.writes_completed += @intFromBool(self.write_flush_needed(write.zone));
                write.callback(write);
                return;
            }

            self.start_write(write);
        }

        pub fn flush_sectors(
            self: *Storage,
            callback: *const fn (flush: *Storage.Flush) void,
            flush: *Storage.Flush,
        ) void {
            assert(!IO.dsync_all);
            assert(!self.completed_writes_flushed());

            flush.* = .{
                .completion = undefined,
                .callback = callback,
                .writes_completed = self.durable.writes_completed,
            };

            self.io.fsync(*Storage, self, flush_sectors_callback, &flush.completion, self.fd);
        }

        fn flush_sectors_callback(
            storage: *Storage,
            completion: *IO.Completion,
            result: IO.FsyncError!void,
        ) void {
            _ = result catch @panic("fsync failure");
            const flush: *Storage.Flush = @fieldParentPtr("completion", completion);

            assert(!IO.dsync_all);
            assert(flush.writes_completed <= storage.durable.writes_completed);
            assert(storage.durable.writes_persisted < flush.writes_completed);

            storage.durable.writes_persisted = flush.writes_completed;
            flush.callback(flush);
        }

        /// Ensures that the read or write is within bounds and intends to read or write some bytes.
        fn assert_bounds(self: *Storage, buffer: []const u8, offset: u64) void {
            _ = self;
            _ = offset;

            assert(buffer.len > 0);
        }
    };
}
