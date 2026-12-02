const std = @import("std");
const builtin = @import("builtin");
const stdx_options = @import("stdx_options");

const assert = std.debug.assert;

comptime {
    // Benchmark mode must not be set for non-test builds.
    if (!builtin.is_test) assert(!stdx_options.benchmark);
}

pub const common = @import("io/common.zig");

const IO_Linux = @import("io/linux.zig").IO;
const IO_LinuxEpoll = @import("io/linux_epoll.zig").IO;
const IO_Darwin = @import("io/darwin.zig").IO;
const IO_Windows = @import("io/windows.zig").IO;
const IO_Testing = @import("io/io_testing.zig").IO;

pub const IO = switch (builtin.target.os.tag) {
    .linux => switch (stdx_options.linux_io_backend) {
        // The IO backend on linux is selected at build time, see `build_stdx_module`.
        .io_uring => IO_Linux,
        .epoll => IO_LinuxEpoll,
    },
    .windows => IO_Windows,
    .macos, .tvos, .watchos, .ios => IO_Darwin,
    else => @compileError("IO is not supported for platform"),
};

pub const IOTest = IO_Testing;
