//! Reconstruct a cluster from one or more AOF files.
//! Unlike the WAL, AOF files contain only committed messages.
//!
//! Note that a AOF-recovered cluster is *not* physically identical to the original cluster.
//! It should be logically identical though -- the same data (minus the client table), just in
//! different places.
const std = @import("std");
const stdx = @import("stdx");

const assert = std.debug.assert;
const maybe = stdx.maybe;

const constants = @import("constants.zig");
const vsr = @import("vsr.zig");
const tb = vsr.tigerbeetle;

const MessagePool = vsr.message_pool.MessagePool;
const Message = MessagePool.Message;
const MessageBus = vsr.message_bus.MessageBusType(stdx.IO);
const Header = vsr.Header;

const MiB = stdx.MiB;

const log = std.log.scoped(.aof);

pub const std_options: std.Options = .{
    .log_level = .info,
    .logFn = stdx.log_with_timestamp,
};

const magic_number: u128 = 0xbcd8d3fee406119ed192c4f4c4fc82;

pub const AOFEntry = extern struct {
    /// In case of extreme corruption, start each entry with a fixed random integer,
    /// to allow skipping over corrupted entries.
    magic_number: u128 = magic_number,

    /// The main Message to log.
    /// This is written _without_ O_DIRECT, so sector alignment is not a concern.
    message: [constants.message_size_max]u8 align(@sizeOf(u128)),

    comptime {
        assert(stdx.no_padding(AOFEntry));

        // Ensure the message is the last field in the struct. When writing, the struct is truncated
        // based on the message length, so any fields after it would be truncated.
        assert(std.meta.fieldIndex(AOFEntry, "message").? == std.meta.fields(AOFEntry).len - 1);
    }

    /// Calculate the actual length of the AOFEntry that needs to be written to disk.
    pub fn size_disk(self: *AOFEntry) u64 {
        return @sizeOf(AOFEntry) - self.message.len + self.header().size;
    }

    /// The minimum size of an AOFEntry is when `message` is a Header with no body.
    pub fn size_minimum(self: *AOFEntry) u64 {
        return @sizeOf(AOFEntry) - self.message.len + @sizeOf(Header);
    }

    pub fn header(self: *AOFEntry) *Header.Prepare {
        return @ptrCast(&self.message);
    }

    /// Turn an AOFEntry back into a Message.
    pub fn to_message(self: *AOFEntry, target: *Message.Prepare) void {
        stdx.copy_disjoint(.inexact, u8, target.buffer, self.message[0..self.header().size]);
    }

    pub fn from_message(
        self: *AOFEntry,
        message: *const Message.Prepare,
        last_checksum: *?u128,
    ) void {
        assert(message.header.size <= self.message.len);

        // When writing, entries can backtrack / duplicate, so we don't necessarily have a valid
        // chain. Still, log when that happens. The `aof merge` command can generate a consistent
        // file from entries like these.
        log.debug("from_message: parent {x:0>32} (should == {x:0>32}) our checksum {x:0>32}", .{
            message.header.parent,
            last_checksum.* orelse 0,
            message.header.checksum,
        });
        if (last_checksum.* == null or last_checksum.*.? != message.header.parent) {
            log.info("from_message: parent {x:0>32}, expected {x:0>32} instead", .{
                message.header.parent,
                last_checksum.* orelse 0,
            });
        }
        last_checksum.* = message.header.checksum;

        // The cluster identifier is in the VSR header so we don't need to store it explicitly.
        // The replica that this was logged on will be the replica with this file. If uploaded to
        // object storage, this must be embedded in the filename or path.
        // Whether this replica is the primary can be determined by the view number from the
        // relevant op.
        comptime {
            const fields = std.meta.fieldNames(AOFEntry);
            assert(fields.len == 2);
            assert(std.mem.eql(u8, fields[0], "magic_number"));
            assert(std.mem.eql(u8, fields[1], "message"));
        }

        // Using self.* = .{ .message = undefined } notation causes a `constants.message_size_max`
        // increase in binary size, since Zig embeds the entire static initialization payload in the
        // binary.
        self.* = undefined;
        self.magic_number = magic_number;
        stdx.copy_disjoint(
            .exact,
            u8,
            self.message[0..message.header.size],
            message.buffer[0..message.header.size],
        );
        @memset(self.message[message.header.size..self.message.len], 0);
    }
};

/// The AOF itself is simple and deterministic - but it logs data like the client's id
/// which make things trickier. If you want to compare AOFs between runs, the `debug`
/// CLI command does it by hashing together all checksum_body, operation and timestamp
/// fields.
pub fn AOFType(comptime IO: type) type {
    return struct {
        const AOF = @This();

        io: *IO,
        path: []const u8,
        fd: ?IO.fd_t = null,
        last_checksum: ?u128 = null,

        state: union(enum) {
            /// Store the number of unflushed entries - that is, calls to write() without
            /// checkpoint() to ensure we don't ever buffer more than the WAL can hold.
            writing: struct { unflushed: u64 },

            /// Keep an opaque pointer to the replica to workaround AOF being ?*AOF in Replica, and
            /// @fieldParentPtr being cumbersome with that.
            checkpoint: struct {
                replica: *anyopaque,
                replica_callback: *const fn (*anyopaque) void,
                fsync_completion: IO.Completion,
            },
        } = .{ .writing = .{ .unflushed = 0 } },
        size: usize = 0,

        /// Create an AOF in the dir_fd when given a file name. dir_fd must be opened read write
        /// (except on Windows). This ensures everything (including the dir) is fsync'd
        /// appropriately. Closing dir_fd is the responsibility of the caller, which can be done
        /// immediately after .init() finishes.
        pub fn init(io: *IO, path: []const u8) !AOF {
            assert(std.mem.endsWith(u8, path, ".aof"));

            maybe(std.fs.path.isAbsolute(path));
            return AOF{
                .io = io,
                .path = path,
                .fd = try io.aof_blocking_open(path),
            };
        }

        pub fn close(self: *AOF) void {
            assert(self.fd != null);

            self.io.aof_blocking_close(self.fd.?);
            self.fd = null;
        }

        /// Write a message to disk, with standard blocking IO but using the OS's page cache. The
        /// AOF borrows durability from the write ahead log: if the AOF hasn't been flushed, and the
        /// machine loses power, the op is guaranteed to still be in the WAL.
        pub fn write(self: *AOF, message: *const Message.Prepare) !void {
            assert(self.state == .writing);
            assert(self.state.writing.unflushed < constants.journal_slot_count);

            var entry: AOFEntry align(constants.sector_size) = undefined;
            entry.from_message(
                message,
                &self.last_checksum,
            );

            const size_disk = entry.size_disk();
            const bytes = std.mem.asBytes(&entry);

            try self.io.aof_blocking_write_all(self.fd.?, bytes[0..size_disk]);

            self.size += size_disk;
            self.state.writing.unflushed += 1;
        }

        pub fn sync(self: *AOF) void {
            assert(self.state == .writing);
            assert(self.state.writing.unflushed <= constants.journal_slot_count);
            self.state.writing.unflushed = 0;
        }

        pub fn checkpoint(
            self: *AOF,
            replica: *anyopaque,
            callback: *const fn (*anyopaque) void,
        ) void {
            assert(self.state == .writing);
            assert(self.state.writing.unflushed <= constants.journal_slot_count);

            self.state = .{
                .checkpoint = .{
                    .replica = replica,
                    .fsync_completion = undefined,
                    .replica_callback = callback,
                },
            };

            self.io.fsync(
                *AOF,
                self,
                on_fsync,
                &self.state.checkpoint.fsync_completion,
                self.fd.?,
            );
        }

        fn on_fsync(self: *AOF, completion: *IO.Completion, result: IO.FsyncError!void) void {
            _ = completion;
            _ = result catch @panic("aof fsync failure");

            assert(self.state == .checkpoint);
            const replica = self.state.checkpoint.replica;
            const replica_callback = self.state.checkpoint.replica_callback;
            self.state = .{ .writing = .{ .unflushed = 0 } };

            const stat_file = self.io.aof_blocking_stat(self.path) catch |err| switch (err) {
                error.FileNotFound => blk: {
                    log.info("{s} not found; creating", .{self.path});
                    self.close();
                    assert(self.fd == null);
                    self.fd = self.io.aof_blocking_open(self.path) catch |e| {
                        std.debug.panic("failed to reopen {s} after rotate: {}", .{ self.path, e });
                    };

                    break :blk self.io.aof_blocking_stat(self.path) catch |e| {
                        log.warn("failed to stat aof ({s}): {}", .{ self.path, e });
                        break :blk null;
                    };
                },
                else => blk: {
                    log.warn("failed to stat aof ({s}): {}", .{ self.path, err });
                    break :blk null;
                },
            };

            const stat_fd = self.io.aof_blocking_fstat(self.fd.?) catch |err| blk: {
                log.warn("failed to fstat aof ({s}): {}", .{ self.path, err });
                break :blk null;
            };

            // AOF change detection relies on detecting the file being removed, and *it* will
            // recreate it. It is an error for the operator to try and create file externally
            // (eg, touch tigerbeetle.aof).
            //
            // Warn the operator strongly if this happens.
            if (stat_fd != null and stat_file != null and stat_fd.?.inode != stat_file.?.inode) {
                log.err("AOF inode mismatch detected - the AOF file path is not the same as " ++
                    "the open file descriptor being written to.", .{});
                log.err(
                    "Move {s} out the way, and let tigerbeetle recreate the AOF.",
                    .{self.path},
                );
            }

            replica_callback(replica);
        }

        pub fn validate(self: *AOF, allocator: std.mem.Allocator, last_checksum: ?u128) !void {
            var validation_target: AOFEntry = undefined;

            var validation_checksums = std.AutoHashMap(u128, void).init(allocator);
            defer validation_checksums.deinit();

            var it = Iterator{
                .file_descriptor = self.fd.?,
                .io = self.io,
                .size = self.size,
            };

            // The iterator only does simple chain validation, but we can have backtracking
            // or duplicates, and still have a valid AOF. Handle this by keeping track of
            // every checksum we've seen so far, and considering it OK as long as we've seen
            // a parent.
            it.validate_chain = false;

            var last_entry: ?*AOFEntry = null;

            while (try it.next(&validation_target)) |entry| {
                const header = entry.header();

                if (entry.header().op == 1) {
                    // For op=1, put its parent in our list of seen checksums too.
                    // This handles the case where it gets replayed, but we don't record
                    // op=0 so the assert below would fail.
                    // It's needed for simulator validation only (aof merge uses a
                    // different method to walk down AOF entries).
                    try validation_checksums.put(header.parent, {});
                } else {
                    // (Null due to state sync skipping commits.)
                    maybe(validation_checksums.get(header.parent) == null);
                }

                try validation_checksums.put(header.checksum, {});

                last_entry = entry;
            }

            if (last_checksum) |checksum| {
                if (last_entry.?.header().checksum != checksum) {
                    return error.ChecksumMismatch;
                }
                log.info("validated all aof entries. last entry checksum {x:0>32} matches " ++
                    " supplied {x:0>32}", .{ last_entry.?.header().checksum, checksum });
            } else {
                log.info("validated present aof entries.", .{});
            }
        }

        pub fn reset(self: *AOF) void {
            self.state = .{ .writing = .{ .unflushed = 0 } };
        }

        pub const ReplayClient = struct {
            const Client = vsr.ClientType(tb.Operation, MessageBus);

            client: *Client,
            io: *IO,
            message_pool: *MessagePool,
            inflight_message: ?*Message.Request = null,

            pub fn init(
                io: *IO,
                allocator: std.mem.Allocator,
                time: stdx.Time,
                cluster: u128,
                addresses: []stdx.SocketAddress,
            ) !ReplayClient {
                assert(addresses.len > 0);
                assert(addresses.len <= constants.replicas_max);

                var message_pool = try allocator.create(MessagePool);
                errdefer allocator.destroy(message_pool);

                var client = try allocator.create(Client);
                errdefer allocator.destroy(client);

                message_pool.* = try MessagePool.init(allocator, .client);
                errdefer message_pool.deinit(allocator);

                client.* = try Client.init(
                    allocator,
                    time,
                    message_pool,
                    .{
                        // Use a deterministic client id, so that replaying the same AOF against
                        // different new clusters yields physically identical data files.
                        // (It must be based on release so that clusters which have upgraded at some
                        // point will need a separate "aof recover" invocation for each release.)
                        .id = constants.config.process.release.value,
                        .cluster = cluster,
                        .replica_count = @intCast(addresses.len),
                        .aof_recovery = true,
                        .message_bus_options = .{
                            .configuration = addresses,
                            .io = io,
                            .trace = null,
                            .time = time,
                        },
                    },
                );
                errdefer client.deinit(allocator);

                client.register(register_callback, undefined);
                while (client.request_inflight != null) {
                    client.tick();
                    try io.run_for_ns(constants.tick_ms * std.time.ns_per_ms);
                }

                return .{
                    .io = io,
                    .message_pool = message_pool,
                    .client = client,
                };
            }

            pub fn deinit(self: *ReplayClient, allocator: std.mem.Allocator) void {
                self.client.deinit(allocator);
                self.message_pool.deinit(allocator);

                allocator.destroy(self.client);
                allocator.destroy(self.message_pool);
            }

            pub fn replay(self: *ReplayClient, iterator: *Iterator) !void {
                var target: AOFEntry = undefined;

                while (try iterator.next(&target)) |entry| {
                    // Skip replaying reserved messages and messages not marked for playback.
                    const header = entry.header();
                    assert(header.cluster == self.client.cluster);
                    if (!ReplayClient.replay_message(header)) continue;

                    const message = self.client.get_message().build(.request);
                    errdefer self.client.release_message(message.base());

                    assert(self.inflight_message == null);
                    self.inflight_message = message;

                    entry.to_message(message.base().build(.prepare));

                    message.header.* = .{
                        .client = self.client.id,
                        .cluster = self.client.cluster,
                        .command = .request,
                        .operation = header.operation,
                        .size = header.size,
                        .timestamp = header.timestamp,
                        .view = 0,
                        .parent = 0,
                        .session = 0,
                        .request = 0,
                        .release = header.release,
                        .previous_request_latency = 0,
                    };

                    self.client.raw_request(
                        ReplayClient.replay_callback,
                        @intFromPtr(self),
                        message,
                    );

                    // Process messages one by one for now
                    while (self.client.request_inflight != null) {
                        self.client.tick();
                        try self.io.run_for_ns(constants.tick_ms * std.time.ns_per_ms);
                    }
                }
            }

            /// If a message should be replayed when recovering the AOF. This allows skipping over
            /// things like lookup_ and queries, that have no affect on the final state, but take up
            /// a lot of time when replaying.
            pub fn replay_message(header: *Header.Prepare) bool {
                if (header.operation.vsr_reserved()) return false;
                const state_machine_operation = header.operation.cast(tb.Operation);
                switch (state_machine_operation) {
                    .create_accounts,
                    .create_transfers,
                    .deprecated_create_accounts_sparse,
                    .deprecated_create_transfers_sparse,
                    .deprecated_create_accounts_unbatched,
                    .deprecated_create_transfers_unbatched,
                    => return true,

                    // Pulses are replayed to handle pending transfer expiry.
                    .pulse => return true,

                    else => return false,
                }
            }

            fn register_callback(
                user_data: u128,
                result: *const vsr.RegisterResult,
            ) void {
                _ = user_data;
                _ = result;
            }

            fn replay_callback(
                user_data: u128,
                operation: vsr.Operation,
                timestamp: u64,
                result: []align(constants.cache_line_size) const u8,
            ) void {
                _ = operation;
                _ = timestamp;
                _ = result;

                const self: *ReplayClient = @ptrFromInt(@as(usize, @intCast(user_data)));
                assert(self.inflight_message != null);
                self.inflight_message = null;
            }
        };

        /// Return an iterator into an AOF, to read entries one by one. This also validates that
        /// both the header and body checksums of the read entry are valid, and that all checksums
        /// chain correctly.
        pub const Iterator = struct {
            const skip_buffer_size = 1 * MiB;

            io: *IO,
            file_descriptor: IO.fd_t,
            size: u64,
            offset: u64 = 0,

            validate_chain: bool = true,
            last_checksum: ?u128 = null,

            pub fn init(io: *IO, path: []const u8) !Iterator {
                assert(io.io_std != null);
                const file = try std.Io.Dir.cwd().openFile(
                    io.io_std.?,
                    path,
                    .{ .mode = .read_only },
                );
                errdefer file.close(io.io_std.?);

                const size = (try file.stat(io.io_std.?)).size;

                return Iterator{ .io = io, .file_descriptor = file.handle, .size = size };
            }

            pub fn next(it: *Iterator, target: *AOFEntry) !?*AOFEntry {
                if (it.offset >= it.size) return null;

                const buf = std.mem.asBytes(target);
                const bytes_read = try it.io.aof_blocking_pread_all(
                    it.file_descriptor,
                    buf,
                    it.offset,
                );

                // size_disk relies on information that was stored on disk, so further verify we
                // have read at least the minimum permissible.
                if (bytes_read < target.size_minimum() or
                    bytes_read < target.size_disk())
                {
                    return error.AOFShortRead;
                }

                if (target.magic_number != magic_number) {
                    return error.AOFMagicNumberMismatch;
                }

                const header = target.header();
                if (!header.valid_checksum()) {
                    return error.AOFChecksumMismatch;
                }

                if (!header.valid_checksum_body(target.message[@sizeOf(Header)..header.size])) {
                    return error.AOFBodyChecksumMismatch;
                }

                // Ensure this file has a consistent hash chain
                if (it.validate_chain) {
                    if (it.last_checksum != null and it.last_checksum.? != header.parent) {
                        return error.AOFChecksumChainMismatch;
                    }
                }

                it.last_checksum = header.checksum;

                it.offset += target.size_disk();

                return target;
            }

            pub fn reset(it: *Iterator) !void {
                it.offset = 0;
            }

            pub fn close(it: *Iterator) void {
                it.io.aof_blocking_close(it.file_descriptor);
            }

            /// Try skip ahead to the next entry in a potentially corrupted AOF file
            /// by searching from our current position for the next magic_number, seeking
            /// to it, and setting our internal position correctly.
            pub fn skip(it: *Iterator, allocator: std.mem.Allocator, count: usize) !void {
                var skip_buffer = try allocator.alloc(u8, skip_buffer_size);
                defer allocator.free(skip_buffer);

                var search_start = count;
                while (it.offset < it.size) {
                    const bytes_read = try it.io.aof_blocking_pread_all(
                        it.file_descriptor,
                        skip_buffer,
                        it.offset,
                    );
                    const offset = std.mem.findPos(
                        u8,
                        skip_buffer[0..bytes_read],
                        search_start,
                        std.mem.asBytes(&magic_number),
                    );

                    if (offset) |offset_bytes| {
                        it.offset += offset_bytes;
                        break;
                    } else if (bytes_read < skip_buffer.len) {
                        assert(it.offset + bytes_read == it.size);
                        it.offset = it.size;
                        break;
                    } else {
                        // Keep enough overlap to recognize a marker split across reads.
                        it.offset += bytes_read - (@sizeOf(@TypeOf(magic_number)) - 1);
                        search_start = 0;
                    }
                }
            }
        };

        pub fn merge(
            io: *IO,
            allocator: std.mem.Allocator,
            input_paths: []const []const u8,
            output_path: []const u8,
        ) !void {
            assert(io.io_std != null);
            var stdout_writer = std.Io.File.stdout().writerStreaming(io.io_std.?, &.{});
            const stdout = &stdout_writer.interface;

            var aofs: [constants.members_max]Iterator = undefined;
            var aof_count: usize = 0;
            defer for (aofs[0..aof_count]) |*it| it.close();

            assert(input_paths.len <= aofs.len);

            const EntryInfo = struct {
                aof: *Iterator,
                index: u64,
                size: u64,
                checksum: u128,
                parent: u128,
            };

            var message_pool = try MessagePool.init_capacity(allocator, 1);
            defer message_pool.deinit(allocator);

            var entries_by_parent = std.AutoHashMap(u128, EntryInfo).init(allocator);
            defer entries_by_parent.deinit();

            var target = try allocator.create(AOFEntry);
            defer allocator.destroy(target);

            const dir_fd = try io.open_dir(std.fs.path.dirname(output_path) orelse ".");
            defer stdx.posix.close(dir_fd);

            for (input_paths) |input_path| {
                aofs[aof_count] = try Iterator.init(io, input_path);
                aof_count += 1;
            }
            assert(aof_count > 0);
            assert(aof_count <= constants.members_max);

            var output_aof = try AOF.init(io, output_path);

            // First, iterate all AOFs and build a mapping between parent checksums and where the
            // entry is located.
            try stdout.print("Building checksum map...\n", .{});
            var current_parent: ?u128 = null;
            for (aofs[0..aof_count], 0..) |*aof, i| {
                // While building our checksum map, don't validate our hash chain. We might have a
                // file that has a broken chain, but still contains valid data that can be used for
                // recovery with other files.
                aof.validate_chain = false;

                while (true) {
                    var entry = aof.next(target) catch |err| {
                        switch (err) {
                            // If our magic number is corrupted, skip to the next entry.
                            error.AOFMagicNumberMismatch => {
                                try stdout.print(
                                    "{s}: Skipping entry with corrupted magic number.\n",
                                    .{input_paths[i]},
                                );
                                try aof.skip(allocator, 0);
                                continue;
                            },

                            // Otherwise, we need to skip over our valid magic number, to the next
                            // one (since the pointer is only updated after a successful read,
                            // calling .skip(0)) will not do anything here.
                            error.AOFChecksumMismatch, error.AOFBodyChecksumMismatch => {
                                try stdout.print(
                                    "{s}: Skipping entry with corrupted checksum.\n",
                                    .{input_paths[i]},
                                );
                                try aof.skip(allocator, 1);
                                continue;
                            },

                            error.AOFShortRead => {
                                try stdout.print(
                                    "{s}: Skipping truncated entry at EOF.\n",
                                    .{input_paths[i]},
                                );
                                break;
                            },

                            else => @panic("Unexpected Error"),
                        }
                        break;
                    };

                    if (entry == null) {
                        break;
                    }

                    const header = entry.?.header();
                    const checksum = header.checksum;
                    const parent = header.parent;

                    if (current_parent == null) {
                        try stdout.print(
                            "The root checksum will be {x:0>32} from {s}.\n",
                            .{ parent, input_paths[i] },
                        );
                        current_parent = parent;
                    }

                    const v = try entries_by_parent.getOrPut(parent);
                    if (v.found_existing) {
                        // If the entry already exists in our mapping, and it's identical, that's
                        // OK. If it's not however, it indicates the log has been forked somehow.
                        assert(v.value_ptr.checksum == checksum);
                    } else {
                        v.value_ptr.* = .{
                            .aof = aof,
                            .index = aof.offset - entry.?.size_disk(),
                            .size = entry.?.size_disk(),
                            .checksum = checksum,
                            .parent = parent,
                        };
                    }
                }
                try stdout.print(
                    "Finished processing {s} - extracted {} usable entries.\n",
                    .{ input_paths[i], entries_by_parent.count() },
                );
            }

            // Next, start from our root checksum, walk down the hash chain until there's nothing
            // left. We currently take the root checksum as the first entry in the first AOF.
            while (entries_by_parent.count() > 0) {
                const message = message_pool.get_message(.prepare);
                defer message_pool.unref(message);

                assert(current_parent != null);
                const entry = entries_by_parent.getPtr(current_parent.?) orelse unreachable;

                const buf = std.mem.asBytes(target)[0..entry.size];
                const bytes_read = try io.aof_blocking_pread_all(
                    entry.aof.file_descriptor,
                    buf,
                    entry.index,
                );

                // None of these conditions should happen, but double check them to prevent TOCTOUs.
                if (bytes_read != target.size_disk()) {
                    @panic("unexpected short read while reading AOF entry");
                }

                const header = target.header();
                if (!header.valid_checksum()) {
                    @panic("unexpected checksum error while merging");
                }

                if (!header.valid_checksum_body(target.message[@sizeOf(Header)..header.size])) {
                    @panic("unexpected body checksum error while merging");
                }

                target.to_message(message);
                try output_aof.write(
                    message,
                );

                current_parent = entry.checksum;
                _ = entries_by_parent.remove(entry.parent);
            }

            output_aof.close();

            // Validate the newly created output file
            try stdout.print("Validating Output {s}\n", .{output_path});

            var it = try Iterator.init(io, output_path);
            defer it.close();

            var first_checksum: ?u128 = null;
            var last_checksum: ?u128 = null;

            while (try it.next(target)) |entry| {
                const header = entry.header();
                if (first_checksum == null) {
                    first_checksum = header.checksum;
                }

                last_checksum = header.checksum;
            }

            try stdout.print(
                "AOF {s} validated. Starting checksum: {x:0>32} Ending checksum: {x:0>32}\n",
                .{ output_path, first_checksum orelse 0, last_checksum orelse 0 },
            );
        }
    };
}

const testing = std.testing;

const T = struct {
    const AOF = AOFType(stdx.IO);

    tmp_dir: testing.TmpDir,
    path: []const u8,
    io: stdx.IO,

    fn init(self: *T) !void {
        const allocator = testing.allocator;
        self.tmp_dir = testing.tmpDir(.{});
        errdefer self.tmp_dir.cleanup();

        const tmp_dir_path = try self.tmp_dir.dir.realPathFileAlloc(testing.io, ".", allocator);
        defer allocator.free(tmp_dir_path);

        self.path = try std.fs.path.join(allocator, &.{ tmp_dir_path, "fuzz.aof" });
        errdefer allocator.free(self.path);

        self.io = try stdx.IO.init(32, 0, testing.io);
    }

    fn deinit(self: *T) void {
        self.io.deinit();
        testing.allocator.free(self.path);
        self.tmp_dir.cleanup();
    }

    fn generate_aof(self: *T, prng: *stdx.PRNG, checksums: []u128) !void {
        assert(checksums.len <= constants.journal_slot_count);
        var aof = try AOF.init(&self.io, self.path);
        defer aof.close();

        var pool = try MessagePool.init_capacity(testing.allocator, 1);
        defer pool.deinit(testing.allocator);

        const message = pool.get_message(.prepare);
        defer pool.unref(message);

        const root = Header.Prepare.root(0);
        var parent = root.checksum;
        var request: u32 = 0;
        for (checksums, 0..) |*checksum, index| {
            draw_prepare(prng, message);
            const header = message.header;
            header.parent = parent;
            header.op = index + 1;
            header.commit = index;
            header.timestamp = index + 1;
            if (header.operation != .pulse) {
                request += 1;
                header.request = request;
            }
            header.set_checksum();
            assert(header.invalid() == null);

            try aof.write(message);
            checksum.* = header.checksum;
            parent = header.checksum;
        }
    }

    fn write_skip_boundary_case(self: *T, entry: *AOFEntry) !void {
        // Model a damaged prefix with a false magic marker inside a body. The surviving
        // entry is still 16-byte aligned, but the false marker shifts skip's read windows.
        const false_offset = @sizeOf(u128) + @sizeOf(Header) + 1;
        const entry_offset = false_offset + AOF.Iterator.skip_buffer_size - 1;
        assert(entry_offset % @sizeOf(u128) == 0);
        const bytes = try testing.allocator.alloc(u8, entry_offset + entry.size_disk());
        defer testing.allocator.free(bytes);

        @memset(bytes, 0);

        stdx.copy_disjoint(
            .exact,
            u8,
            bytes[false_offset..][0..@sizeOf(u128)],
            std.mem.asBytes(&magic_number),
        );
        stdx.copy_disjoint(
            .exact,
            u8,
            bytes[entry_offset..],
            std.mem.asBytes(entry)[0..entry.size_disk()],
        );

        try std.Io.Dir.cwd().writeFile(testing.io, .{ .sub_path = self.path, .data = bytes });
    }

    const Operation = enum(u8) {
        pulse = @intFromEnum(tb.Operation.pulse),
        lookup_accounts = @intFromEnum(tb.Operation.lookup_accounts),
    };

    fn draw_prepare(
        prng: *stdx.PRNG,
        message: *Message.Prepare,
    ) void {
        const operation: Operation = prng.enum_uniform(Operation);

        const body_size: u32 = switch (operation) {
            .pulse => 0,
            .lookup_accounts => tb.Operation.lookup_accounts.event_max(
                constants.message_body_size_max,
            ) * @sizeOf(tb.Account),
        };

        message.header.* = .{
            .command = .prepare,
            .operation = switch (operation) {
                .pulse => .pulse,
                .lookup_accounts => vsr.Operation.from(tb.Operation, .lookup_accounts),
            },
            .cluster = 0,
            .release = constants.config.process.release,
            .view = 0,
            .size = @intCast(@sizeOf(Header) + body_size),

            .parent = 1,
            .op = 1,
            .commit = 0,
            .timestamp = 1,
            .client = if (operation == .pulse) 0 else 1,
            .request = if (operation == .pulse) 0 else 1,
            .request_checksum = 0,
            .checkpoint_id = 0,
        };
        // AOF validates body checksums, not the operation's payload format.
        prng.fill(message.body_used());
        message.header.set_checksum_body(message.body_used());
        message.header.set_checksum();

        assert(message.header.invalid() == null);
        assert(message.header.valid_checksum());
        assert(message.header.valid_checksum_body(message.body_used()));
        assert(message.header.size % 16 == 0);
    }
};

test "aof skip straddled magic" {
    var t: T = undefined;
    try t.init();
    defer t.deinit();

    var prng = stdx.PRNG.from_seed(42);
    var checksums: [1]u128 = undefined;
    try t.generate_aof(&prng, &checksums);
    const target = try testing.allocator.create(AOFEntry);
    defer testing.allocator.destroy(target);

    {
        var iterator = try T.AOF.Iterator.init(&t.io, t.path);
        defer iterator.close();

        try testing.expect((try iterator.next(target)) != null);
    }

    try t.write_skip_boundary_case(target);

    var iterator = try T.AOF.Iterator.init(&t.io, t.path);
    defer iterator.close();

    // Follow merge's recovery path: bad magic, then a false candidate with a bad checksum.
    try testing.expectError(error.AOFMagicNumberMismatch, iterator.next(target));
    try iterator.skip(testing.allocator, 0);

    const false_offset = @sizeOf(u128) + @sizeOf(Header) + 1;
    try testing.expectEqual(false_offset, iterator.offset);
    try testing.expectError(error.AOFChecksumMismatch, iterator.next(target));
    try iterator.skip(testing.allocator, 1);

    try testing.expectEqual(false_offset + T.AOF.Iterator.skip_buffer_size - 1, iterator.offset);

    const entry = (try iterator.next(target)).?;
    try testing.expectEqual(checksums[0], entry.header().checksum);
    try testing.expect((try iterator.next(target)) == null);
}

test "aof write / read" {
    const io_std = std.testing.io;
    const IO = stdx.IO;
    const AOF = AOFType(IO);
    const AOFIterator = AOF.Iterator;

    const allocator = std.testing.allocator;

    var tmp_dir = std.testing.tmpDir(.{});
    defer tmp_dir.cleanup();

    const tmp_dir_realpath = try tmp_dir.dir.realPathFileAlloc(io_std, ".", allocator);
    defer allocator.free(tmp_dir_realpath);

    const aof_file_path = try std.fs.path.join(allocator, &.{ tmp_dir_realpath, "test.aof" });
    defer allocator.free(aof_file_path);

    var io = try IO.init(32, 0, io_std);
    defer io.deinit();

    const dir_fd = try io.open_dir(".");
    defer stdx.posix.close(dir_fd);

    var aof = try AOF.init(&io, aof_file_path);

    var message_pool = try MessagePool.init_capacity(allocator, 2);
    defer message_pool.deinit(allocator);

    const demo_message = message_pool.get_message(.prepare);
    defer message_pool.unref(demo_message);

    const target = try allocator.create(AOFEntry);
    defer allocator.destroy(target);

    const demo_payload = "hello world";

    // The command / operation used here don't matter - we verify things bitwise.
    demo_message.header.* = .{
        .op = 0,
        .commit = 0,
        .view = 0,
        .client = 0,
        .request = 0,
        .parent = 0,
        .request_checksum = 0,
        .cluster = 0,
        .timestamp = 0,
        .checkpoint_id = 0,
        .release = vsr.Release.minimum,
        .command = .prepare,
        .operation = @enumFromInt(4),
        .size = @intCast(@sizeOf(Header) + demo_payload.len),
    };

    stdx.copy_disjoint(.exact, u8, demo_message.body_used(), demo_payload);
    demo_message.header.set_checksum_body(demo_payload);
    demo_message.header.set_checksum();

    try aof.write(demo_message);
    aof.close();

    var it = try AOFIterator.init(&io, aof_file_path);
    defer it.close();

    const read_entry = (try it.next(target)).?;

    // Check that to_message also works as expected
    const read_message = message_pool.get_message(.prepare);
    defer message_pool.unref(read_message);

    read_entry.to_message(read_message);
    try testing.expect(std.mem.eql(
        u8,
        demo_message.buffer[0..demo_message.header.size],
        read_message.buffer[0..read_message.header.size],
    ));

    try testing.expect(std.mem.eql(
        u8,
        demo_message.buffer[0..demo_message.header.size],
        read_entry.message[0..read_entry.header().size],
    ));

    // Ensure our iterator works correctly and stops at EOF.
    try testing.expect((try it.next(target)) == null);
}

test "aof merge" {}

const CLIArgs = union(enum) {
    recover: struct {
        cluster: u128,
        addresses: []const u8,
        @"--": void,
        path: []const u8,
    },
    debug: struct {
        @"--": void,
        path: []const u8,
    },
    merge: struct {
        @"--": void,
        paths: []const []const u8,
    },

    pub const help =
        \\Usage:
        \\
        \\  aof [-h | --help]
        \\
        \\  aof recover --cluster=<integer> --addresses=<addresses> <path>
        \\
        \\  aof debug <path>
        \\
        \\  aof merge -- path.aof ... <path.aof n>
        \\
        \\
        \\Commands:
        \\
        \\  recover  Recover a recorded AOF file at <path> to a TigerBeetle cluster running
        \\           at <addresses>. Said cluster must be running with aof_recovery = true
        \\           and have the same cluster ID as the source. The AOF must have a consistent
        \\           hash chain, which can be ensured using the `merge` subcommand.
        \\
        \\  debug    Print all entries that have been recorded in the AOF file at <path>
        \\           to stdout. Checksums are verified, and aof will panic if an invalid
        \\           checksum is encountered, so this can be used to check the validity
        \\           of an AOF file. Prints a final hash of all data entries in the AOF.
        \\
        \\  merge    Walk through multiple AOF files, extracting entries from each one
        \\           that pass validation, and build a single valid AOF. The first entry
        \\           of the first specified AOF file will be considered the root hash.
        \\           Can also be used to merge multiple incomplete AOF files into one,
        \\           or re-order a single AOF file. Will output to `merged.aof`.
        \\
        \\           NB: Make sure to run merge with at least half of the replicas' AOFs,
        \\           otherwise entries might be lost.
        \\
        \\Options:
        \\
        \\  -h, --help
        \\        Print this help message and exit.
        \\
    ;
};

pub fn main(init: std.process.Init) !void {
    var gpa_instance: std.heap.DebugAllocator(.{}) = .{};
    const gpa = gpa_instance.allocator();

    var time_os: stdx.TimeOS = .{};
    const time = time_os.interface();

    var flags = stdx.Flags.init(gpa);
    defer flags.deinit(gpa);

    const args = flags.parse(CLIArgs, init.minimal.args);

    const target = try gpa.create(AOFEntry);
    defer gpa.destroy(target);

    const IO = stdx.IO;
    var io = try IO.init(32, 0, init.io);
    defer io.deinit();

    const AOF = AOFType(IO);
    const AOFReplayClient = AOF.ReplayClient;
    const AOFIterator = AOF.Iterator;

    switch (args) {
        .recover => |command| {
            var it = try AOFIterator.init(&io, command.path);
            defer it.close();

            var addresses_buffer: [constants.replicas_max]stdx.SocketAddress = undefined;
            const addresses_parsed = try vsr.parse_addresses(command.addresses, &addresses_buffer);
            var replay =
                try AOFReplayClient.init(&io, gpa, time, command.cluster, addresses_parsed);
            defer replay.deinit(gpa);

            try replay.replay(&it);
        },
        .debug => |command| {
            var it = try AOFIterator.init(&io, command.path);
            defer it.close();

            var data_checksum: [32]u8 = undefined;
            var blake3 = std.crypto.hash.Blake3.init(.{});

            var stdout_writer = std.Io.File.stdout().writerStreaming(io.io_std.?, &.{});
            const stdout = &stdout_writer.interface;
            while (try it.next(target)) |entry| {
                const header = entry.header();
                if (!AOFReplayClient.replay_message(header)) continue;

                try stdout.print("{f}\n", .{
                    header,
                });

                // The body isn't the only important information, there's also the operation
                // and the timestamp which are in the header. Include those in our hash too.
                blake3.update(std.mem.asBytes(&header.checksum_body));
                blake3.update(std.mem.asBytes(&header.timestamp));
                blake3.update(std.mem.asBytes(&header.operation));
            }
            blake3.final(data_checksum[0..]);
            try stdout.print(
                "\nData checksum chain: {}\n",
                .{@as(u128, @bitCast(data_checksum[0..@sizeOf(u128)].*))},
            );
        },
        .merge => |merge| {
            if (merge.paths.len == 0) vsr.fatal(.cli, "missing paths", .{});
            if (merge.paths.len > constants.members_max) vsr.fatal(.cli, "too many paths", .{});

            assert(merge.paths.len > 0);
            assert(merge.paths.len <= constants.members_max);
            try AOF.merge(&io, gpa, merge.paths, "prepared.aof");
        },
    }
}
