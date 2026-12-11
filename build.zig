const std = @import("std");
const builtin = @import("builtin");
// NB: Don't import anything from `./src` to keep compile times low.

const assert = std.debug.assert;
const Query = std.Target.Query;

const VoprStateMachine = enum { testing, accounting };
const VoprLog = enum { short, full };

// The minimum client version allowed to connect. This has implications for backwards
// compatibility and the upgrade path for replicas and clients. If there's no overlap
// between a replica version and minimum client version - eg, replica 0.15.4 requires
// client 0.15.4 - it means that upgrading requires coordination with clients, which
// will be very inconvenient for operators.
//
// NB: grep for 'TODO(client_release)' after changing!
const release_client_min = "0.16.4";

// TigerBeetle binary requires certain CPU feature and supports a closed set of CPUs. Here, we
// specify exactly which features the binary needs.
fn resolve_target(b: *std.Build, target_requested: ?[]const u8) !std.Build.ResolvedTarget {
    const target_host = @tagName(builtin.target.cpu.arch) ++ "-" ++ @tagName(builtin.target.os.tag);
    const target = target_requested orelse target_host;
    const triples = .{
        "aarch64-linux",
        "aarch64-macos",
        "x86_64-linux",
        "x86_64-macos",
        "x86_64-windows",
    };
    const cpus = .{
        "baseline+aes+neon",
        "baseline+aes+neon",
        "x86_64_v3+aes",
        "x86_64_v3+aes",
        "x86_64_v3+aes",
    };

    const arch_os, const cpu = inline for (triples, cpus) |triple, cpu| {
        if (std.mem.eql(u8, target, triple)) break .{ triple, cpu };
    } else {
        std.log.err("unsupported target: '{s}'", .{target});
        return error.UnsupportedTarget;
    };
    const query = try Query.parse(.{
        .arch_os_abi = arch_os,
        .cpu_features = cpu,
    });
    return b.resolveTargetQuery(query);
}

const zig_version = std.SemanticVersion{
    .major = 0,
    .minor = 16,
    .patch = 0,
};

comptime {
    const zig_version_equal =
        zig_version.major == builtin.zig_version.major and
        zig_version.minor == builtin.zig_version.minor and
        zig_version.patch == builtin.zig_version.patch;
    if (!zig_version_equal) {
        @compileError(std.fmt.comptimePrint(
            "unsupported zig version: expected {f}, found {f}",
            .{ zig_version, builtin.zig_version },
        ));
    }
}

pub const ABIOptions = struct {
    vsr_module: *std.Build.Module,
    stdx_module: *std.Build.Module,
};

pub const TigerBeetleABI = struct {
    pub fn build_module(_: *const @This(), b: *std.Build, _: ABIOptions) *std.Build.Module {
        return b.createModule(.{ .root_source_file = b.path("src/abi.zig") });
    }
};

pub const InstallOptions = struct {
    binary_name: []const u8,
    install_dir: ?[]const u8,
};

pub fn build(b: *std.Build) !void {
    const mode = b.standardOptimizeOption(.{ .preferred_optimize_mode = .ReleaseSafe });

    const target_option = b.option(
        []const u8,
        "target",
        "The CPU architecture and OS to build for",
    );
    const target = try resolve_target(b, target_option);

    const abi_builder: TigerBeetleABI = .{};

    try build_with_options(b, &abi_builder, .{
        .ci = b.option(bool, "ci", "Enable full test suite") orelse false,
        .mode = mode,
        .target = target,
        .install_options = .{
            .binary_name = "tigerbeetle",
            .install_dir = "..",
        },
    });

    // TODO(Zig): As of 0.16.0 the x86_64 backend has known miscompilations, so LLVM is the default.
    force_llvm(b);
}

pub fn force_llvm(b: *std.Build) void {
    const use_llvm = b.option(
        bool,
        "llvm",
        "Always use the LLVM backend (default: true), disable for quicker Debug builds",
    ) orelse true;

    if (use_llvm) {
        for (b.top_level_steps.values()) |top_level_step| {
            use_llvm_step(&top_level_step.step);
        }
    }
}

fn use_llvm_step(step: *std.Build.Step) void {
    if (step.cast(std.Build.Step.Compile)) |compile| {
        if (compile.use_llvm == null) compile.use_llvm = true;
    }
    for (step.dependencies.items) |dependency| {
        use_llvm_step(dependency);
    }
}

pub fn build_with_options(
    b: *std.Build,
    abi_builder: anytype,
    options: struct {
        ci: bool,
        mode: std.builtin.OptimizeMode,
        target: std.Build.ResolvedTarget,
        install_options: InstallOptions,
    },
) !void {
    // A compile error stack trace of 10 is arbitrary in size but helps with debugging.
    b.reference_trace = 10;

    // Top-level steps you can invoke on the command line.
    const build_steps = .{
        .aof = b.step("aof", "Run TigerBeetle AOF Utility"),
        .check = b.step("check", "Check if TigerBeetle compiles"),
        .clients_c = b.step("clients:c", "Build C client library"),
        .clients_c_sample = b.step("clients:c:sample", "Build C client sample"),
        .clients_dotnet = b.step("clients:dotnet", "Build dotnet client shared library"),
        .clients_rust = b.step("clients:rust", "Build Rust client shared library"),
        .clients_go = b.step("clients:go", "Build Go client shared library"),
        .clients_java = b.step("clients:java", "Build Java client shared library"),
        .clients_node = b.step("clients:node", "Build Node client shared library"),
        .clients_python = b.step("clients:python", "Build Python client library"),
        .clients_ruby = b.step("clients:ruby", "Build Ruby client library"),
        .docs = b.step("docs", "Build docs"),
        .fuzz = b.step("fuzz", "Run non-VOPR fuzzers"),
        .fuzz_build = b.step("fuzz:build", "Build non-VOPR fuzzers"),
        .run = b.step("run", "Run TigerBeetle"),
        .ci = b.step("ci", "Run the full suite of CI checks"),
        .scripts = b.step("scripts", "Free form automation scripts"),
        .scripts_build = b.step("scripts:build", "Build automation scripts"),
        .vortex = b.step("vortex", "Full system tests with pluggable client drivers"),
        .vortex_build = b.step("vortex:build", "Build the Vortex"),
        .vortex_driver_zig_build = b.step("vortex:driver:zig", "Build the Vortex Zig driver"),
        .@"test" = b.step("test", "Run all tests"),
        .test_fmt = b.step("test:fmt", "Check formatting"),
        .test_integration = b.step("test:integration", "Run integration tests"),
        .test_integration_build = b.step("test:integration:build", "Build integration tests"),
        .test_unit = b.step("test:unit", "Run unit tests"),
        .test_unit_build = b.step("test:unit:build", "Build unit tests"),
        .test_jni = b.step("test:jni", "Run Java JNI tests"),
        .vopr = b.step("vopr", "Run the VOPR"),
        .vopr_build = b.step("vopr:build", "Build the VOPR"),
    };

    // Build options passed with `-D` flags.
    const build_options = .{
        .multiversion = b.option(
            []const u8,
            "multiversion",
            "Past version to include for upgrades (\"latest\" or \"x.y.z\")",
        ),
        .multiversion_file = b.option(
            []const u8,
            "multiversion-file",
            "Past version to include for upgrades (local binary file)",
        ),
        .config_verify = b.option(bool, "config_verify", "Enable extra assertions.") orelse
            // If `config_verify` isn't set, disable it for `release` builds; otherwise, enable it.
            (options.mode == .Debug),
        .config_release = b.option([]const u8, "config-release", "Release triple."),
        .config_release_client_min = b.option(
            []const u8,
            "config-release-client-min",
            "Minimum client release triple.",
        ),
        .emit_llvm_ir = b.option(bool, "emit-llvm-ir", "Emit LLVM IR (.ll file)") orelse false,
        // The "tigerbeetle version" command includes the build-time commit hash.
        .git_commit = b.option(
            []const u8,
            "git-commit",
            "The git commit revision of the source code.",
        ) orelse std.mem.trimEnd(u8, b.run(
            &.{ "git", "-C", b.path(".").getPath(b), "rev-parse", "--verify", "HEAD" },
        ), "\n"),
        .vopr_state_machine = b.option(
            VoprStateMachine,
            "vopr-state-machine",
            "State machine.",
        ) orelse .accounting,
        .vopr_log = b.option(
            VoprLog,
            "vopr-log",
            "Log only state transitions (short) or everything (full).",
        ) orelse .short,
        .llvm_objcopy = b.option(
            []const u8,
            "llvm-objcopy",
            "Use this llvm-objcopy instead of downloading one",
        ),
        .print_exe = b.option(
            bool,
            "print-exe",
            "Build tasks print the path of the executable",
        ) orelse false,
    };

    if (build_options.config_release == null and build_options.config_release_client_min != null) {
        @panic("must set config-release if setting config-release-client-min");
    }
    if (build_options.config_release_client_min == null and build_options.config_release != null) {
        @panic("must set config-release-client-min if setting config-release");
    }
    assert((build_options.config_release == null) ==
        (build_options.config_release_client_min == null));

    const stdx_module = build_stdx_module(b, .{ .linux_io_backend = .io_uring });

    // On Linux, clients use the lightweight epoll-only IO backend instead of io_uring, for
    // compatibility with older kernels and restricted containers (e.g. Docker with io_uring
    // disabled).
    // All other platforms always use their native IO.
    const stdx_module_client = build_stdx_module(b, .{ .linux_io_backend = .epoll });

    assert(build_options.git_commit.len == 40);
    const vsr_options, const vsr_module = build_vsr_module(b, abi_builder, .{
        .stdx_module = stdx_module,
        .git_commit = build_options.git_commit[0..40].*,
        .config_verify = build_options.config_verify,
        .config_release = build_options.config_release orelse "65535.0.0",
        .config_release_client_min = build_options.config_release_client_min orelse
            release_client_min,
    });
    const vsr_options_client, const vsr_module_client = build_vsr_module(b, abi_builder, .{
        .stdx_module = stdx_module_client,
        .git_commit = build_options.git_commit[0..40].*,
        .config_verify = build_options.config_verify,
        .config_release = build_options.config_release orelse "65535.0.0",
        .config_release_client_min = build_options.config_release_client_min orelse
            release_client_min,
    });

    // For integration tests and vortex, we build an independent copy of TigerBeetle with "real"
    // config and multiversioning.
    const vsr_options_test, const vsr_module_test = build_vsr_module(b, abi_builder, .{
        .stdx_module = stdx_module,
        .git_commit = "bee71e0000000000000000000000000000bee71e".*, // Beetle-hash!
        .config_verify = true,
        .config_release = "65535.0.0",
        .config_release_client_min = release_client_min,
    });

    // 65535.0.0 + 1, to test both sides of upgrades.
    const vsr_options_next_test, const vsr_module_next_test = build_vsr_module(b, abi_builder, .{
        .stdx_module = stdx_module,
        .git_commit = "bee71e0000000000000000000000000000bee71e".*, // Beetle-hash!
        .config_verify = true,
        .config_release = "65535.0.1",
        .config_release_client_min = release_client_min,
    });

    var releases_previous = release_history(b);
    const tigerbeetle_test_previous = fetch_release(
        b,
        releases_previous.next().?,
        options.target,
        options.mode,
    );
    const tigerbeetle_test = build_tigerbeetle_executable_multiversion(b, .{
        .name = options.install_options.binary_name,
        .stdx_module = stdx_module,
        .vsr_module = vsr_module_test,
        .vsr_options = vsr_options_test,
        .llvm_objcopy = build_options.llvm_objcopy,
        .tigerbeetle_previous = tigerbeetle_test_previous,
        .target = options.target,
        .mode = options.mode,
    });

    const tigerbeetle_next_test = build_tigerbeetle_executable_multiversion(b, .{
        .name = options.install_options.binary_name,
        .stdx_module = stdx_module,
        .vsr_module = vsr_module_next_test,
        .vsr_options = vsr_options_next_test,
        .llvm_objcopy = build_options.llvm_objcopy,
        .tigerbeetle_previous = tigerbeetle_test,
        .target = options.target,
        .mode = options.mode,
    });

    const tb_client = build_tb_client(b, .{
        .vsr_module = vsr_module_client,
        .vsr_options = vsr_options_client,
        .mode = options.mode,
    });

    // zig build check
    build_check(b, build_steps.check, .{
        .stdx_module = stdx_module,
        .vsr_module = vsr_module,
        .target = options.target,
        .mode = options.mode,
    });

    const conformance_module = build_conformance(b, .{
        .stdx_module = stdx_module_client,
        .vsr_module = vsr_module_client,
    });

    // zig build, zig build run
    build_tigerbeetle(b, .{
        .run = build_steps.run,
        .install = b.getInstallStep(),
    }, .{
        .install_options = options.install_options,
        .stdx_module = stdx_module,
        .vsr_module = vsr_module,
        .vsr_options = vsr_options,
        .llvm_objcopy = build_options.llvm_objcopy,
        .target = options.target,
        .mode = options.mode,
        .emit_llvm_ir = build_options.emit_llvm_ir,
        .multiversion = build_options.multiversion,
        .multiversion_file = build_options.multiversion_file,
    });

    // zig build aof
    build_aof(b, build_steps.aof, .{
        .stdx_module = stdx_module,
        .vsr_options = vsr_options,
        .target = options.target,
        .mode = options.mode,
    });

    // zig build vortex:drivers:zig
    const vortex_driver_zig = build_vortex_driver_zig(b, .{
        .vortex_driver_zig_build = build_steps.vortex_driver_zig_build,
    }, .{
        .stdx_module = stdx_module_client,
        .tb_client_header = tb_client.header,
        .vsr_module = vsr_module_client,
        .vsr_options = vsr_options_client,
        .target = options.target,
        .mode = options.mode,
        .print_exe = build_options.print_exe,
    });

    const vortex_options = build_vortex_options(b, .{
        .target = options.target,
        .mode = options.mode,
        .tigerbeetle_test = tigerbeetle_test,
        .tigerbeetle_next_test = tigerbeetle_next_test,
        .vortex_driver_zig = vortex_driver_zig,
    });

    // zig build scripts -- ci --language=java
    const scripts = build_scripts(b, .{
        .scripts = build_steps.scripts,
        .scripts_build = build_steps.scripts_build,
    }, .{
        .stdx_module = stdx_module,
        .vsr_options = vsr_options,
        .target = options.target,
    });

    // zig build fuzz -- --events-max=100 lsm_tree 123
    const fuzz = build_fuzz(b, .{
        .fuzz = build_steps.fuzz,
        .fuzz_build = build_steps.fuzz_build,
    }, .{
        .stdx_module = stdx_module,
        .vsr_options_test = vsr_options_test,
        .target = options.target,
        .mode = options.mode,
        .print_exe = build_options.print_exe,
    });

    // zig build test -- "test filter"
    try build_test(b, abi_builder, .{
        .test_unit = build_steps.test_unit,
        .test_unit_build = build_steps.test_unit_build,
        .test_integration = build_steps.test_integration,
        .test_integration_build = build_steps.test_integration_build,
        .test_fmt = build_steps.test_fmt,
        .test_docs = build_steps.docs,
        .@"test" = build_steps.@"test",
    }, .{
        .ci = options.ci,
        .scripts = scripts,
        .fuzz = fuzz,
        .stdx_module = stdx_module,
        .llvm_objcopy = build_options.llvm_objcopy,
        .tb_client_header = tb_client.header,
        .target = options.target,
        .mode = options.mode,
        .vsr_module_test = vsr_module_test,
        .vsr_options_test = vsr_options_test,
        .tigerbeetle_test = tigerbeetle_test,
        .vortex_options = vortex_options,
    });

    // zig build test:jni
    try build_test_jni(b, build_steps.test_jni, .{
        .stdx_module = stdx_module,
        .target = options.target,
        .mode = options.mode,
    });

    // zig build vopr -- 42
    build_vopr(b, .{
        .vopr_build = build_steps.vopr_build,
        .vopr_run = build_steps.vopr,
    }, .{
        .stdx_module = stdx_module,
        .vsr_options_test = vsr_options_test,
        .target = options.target,
        .mode = options.mode,
        .print_exe = build_options.print_exe,
        .vopr_state_machine = build_options.vopr_state_machine,
        .vopr_log = build_options.vopr_log,
    });

    // zig build vortex -- --replica-count=3 --test-duration=1m
    build_vortex(b, .{
        .vortex_build = build_steps.vortex_build,
        .vortex_run = build_steps.vortex,
    }, .{
        .target = options.target,
        .mode = options.mode,
        .stdx_module = stdx_module,
        .vsr_module_test = vsr_module_test,
        .vsr_options_test = vsr_options_test,
        .vortex_options = vortex_options,
        .print_exe = build_options.print_exe,
    });

    // zig build clients:$lang
    build_rust_client(b, build_steps.clients_rust, .{
        .vsr_module = vsr_module_client,
        .vsr_options = vsr_options_client,
        .stdx_module = stdx_module_client,
        .conformance_module = conformance_module,
        .tb_client_header = tb_client.header,
        .mode = options.mode,
    });
    build_go_client(b, build_steps.clients_go, .{
        .vsr_module = vsr_module_client,
        .vsr_options = vsr_options_client,
        .stdx_module = stdx_module_client,
        .conformance_module = conformance_module,
        .tb_client_header = tb_client.header,
        .mode = options.mode,
    });
    build_java_client(b, build_steps.clients_java, .{
        .vsr_module = vsr_module_client,
        .vsr_options = vsr_options_client,
        .stdx_module = stdx_module_client,
        .conformance_module = conformance_module,
        .mode = options.mode,
    });
    build_dotnet_client(b, build_steps.clients_dotnet, .{
        .vsr_module = vsr_module_client,
        .vsr_options = vsr_options_client,
        .stdx_module = stdx_module_client,
        .conformance_module = conformance_module,
        .tb_client = tb_client,
        .mode = options.mode,
    });
    build_node_client(b, build_steps.clients_node, .{
        .vsr_module = vsr_module_client,
        .vsr_options = vsr_options_client,
        .stdx_module = stdx_module_client,
        .conformance_module = conformance_module,
        .mode = options.mode,
    });
    build_python_client(b, build_steps.clients_python, .{
        .vsr_module = vsr_module_client,
        .vsr_options = vsr_options_client,
        .stdx_module = stdx_module_client,
        .conformance_module = conformance_module,
        .tb_client = tb_client,
        .mode = options.mode,
    });
    build_ruby_client(b, build_steps.clients_ruby, .{
        .vsr_module = vsr_module_client,
        .vsr_options = vsr_options_client,
        .stdx_module = stdx_module_client,
        .conformance_module = conformance_module,
        .tb_client_header = tb_client.header,
        .tb_client = tb_client,
        .mode = options.mode,
    });
    build_c_client(b, build_steps.clients_c, .{
        .vsr_module = vsr_module_client,
        .vsr_options = vsr_options_client,
        .tb_client_header = tb_client.header,
        .mode = options.mode,
    });

    // zig build clients:c:sample
    build_clients_c_sample(b, build_steps.clients_c_sample, .{
        .vsr_module = vsr_module_client,
        .vsr_options = vsr_options_client,
        .target = options.target,
        .mode = options.mode,
    });

    // zig build docs
    if (builtin.os.tag == .linux or builtin.os.tag == .macos) {
        build_steps.docs.dependOn(blk: {
            const nested_build = b.addSystemCommand(&.{ b.graph.zig_exe, "build" });
            nested_build.setCwd(b.path("./src/docs_website/"));
            break :blk &nested_build.step;
        });
    }

    // zig build ci
    build_ci(b, build_steps.ci, .{
        .scripts = scripts,
        .git_commit = build_options.git_commit,
    });
}

/// The IO backend used for `stdx.IO` on Linux. This enum is ignored  on other platforms.
pub const LinuxIOBackend = enum { io_uring, epoll };

fn build_stdx_module(
    b: *std.Build,
    options: struct {
        linux_io_backend: LinuxIOBackend,
        target: ?std.Build.ResolvedTarget = null,
        optimize: ?std.builtin.OptimizeMode = null,
    },
) *std.Build.Module {
    const stdx_options = b.addOptions();
    stdx_options.addOption(LinuxIOBackend, "linux_io_backend", options.linux_io_backend);
    // Benchmark run in two modes.
    // - ./zig/zig build test
    // - ./zig/zig build -Drelease test -- "benchmark: name"
    // The former uses small parameter values and is silent.
    // The latter is the real benchmark, which prints the output.
    stdx_options.addOption(bool, "benchmark", for (b.args orelse &.{}) |arg| {
        if (std.mem.startsWith(u8, arg, "benchmark: ")) break true;
    } else false);

    const stdx_module = b.createModule(.{
        .root_source_file = b.path("src/stdx/stdx.zig"),
        .target = options.target,
        .optimize = options.optimize,
    });
    stdx_module.addOptions("stdx_options", stdx_options);
    return stdx_module;
}

fn build_vsr_module(b: *std.Build, abi_builder: anytype, options: struct {
    stdx_module: *std.Build.Module,
    git_commit: [40]u8,
    config_verify: bool,
    config_release: []const u8,
    config_release_client_min: []const u8,
}) struct { *std.Build.Step.Options, *std.Build.Module } {
    // Ideally, we would return _just_ the module here, and keep options an implementation detail.
    // However, currently Zig makes it awkward to provide multiple entry points for a module:
    // https://ziggit.dev/t/suggested-project-layout-for-multiple-entry-point-for-zig-0-12/4219
    //
    // For this reason, we have to return options as well, so that other entry points can
    // essentially re-create identical module.
    const vsr_options = b.addOptions();
    vsr_options.addOption(?[40]u8, "git_commit", options.git_commit[0..40].*);
    vsr_options.addOption(bool, "config_verify", options.config_verify);
    vsr_options.addOption([]const u8, "release", options.config_release);
    vsr_options.addOption([]const u8, "release_client_min", options.config_release_client_min);

    const vsr_module = b.createModule(.{
        .root_source_file = b.path("src/vsr.zig"),
    });
    vsr_module.addImport("stdx", options.stdx_module);
    vsr_module.addImport("abi", abi_builder.build_module(b, .{
        .vsr_module = vsr_module,
        .stdx_module = options.stdx_module,
    }));
    vsr_module.addOptions("vsr_options", vsr_options);

    return .{ vsr_options, vsr_module };
}

/// This is what is called by CI infrastructure, but you can also use it locally. In particular,
///
///     ./zig/zig build ci
///
/// is useful to run locally to get a set of somewhat comprehensive checks without needing many
/// external dependencies.
///
/// Various CI machines pass filters to select a subset of checks:
///
///     ./zig/zig build ci -- all
fn build_ci(
    b: *std.Build,
    step_ci: *std.Build.Step,
    options: struct {
        scripts: *std.Build.Step.Compile,
        git_commit: []const u8,
    },
) void {
    const CIMode = enum {
        smoke, // Quickly check formatting and such.
        @"test", // Main test suite + VOPR + fuzzers, excluding clients.
        aof, // Dedicated test for AOF, which is somewhat slow to run.

        devhub, // Things that run on known-good commit on main branch after merge.
        @"devhub-dry-run",
        amqp,
        default, // smoke + test + building Zig parts of clients.
        all,
    };

    const mode: CIMode = if (b.args) |args| mode: {
        if (args.len != 1) {
            step_ci.dependOn(&b.addFail("invalid CIMode").step);
            return;
        }
        if (std.meta.stringToEnum(CIMode, args[0])) |m| {
            break :mode m;
        } else {
            step_ci.dependOn(&b.addFail("invalid CIMode").step);
            return;
        }
    } else .default;

    const all = mode == .all;
    const default = all or mode == .default;

    if (default or mode == .smoke) {
        build_ci_step(b, step_ci, .{"test:fmt"}, .{});
        build_ci_step(b, step_ci, .{"check"}, .{});
        build_ci_script(b, step_ci, options.scripts, &.{
            "tbclient",
        });

        const build_docs = b.addSystemCommand(&.{ b.graph.zig_exe, "build" });
        build_docs.has_side_effects = true;
        build_docs.cwd = b.path("./src/docs_website");
        step_ci.dependOn(&build_docs.step);
    }
    if (default or mode == .@"test") {
        build_ci_step(b, step_ci, .{"test"}, .{ .max_rss = 4 * GiB });
        build_ci_step(b, step_ci, .{"clients:c:sample"}, .{});
        build_ci_script(b, step_ci, options.scripts, &.{"--help"});

        build_ci_step(b, step_ci, .{ "fuzz", "--", "smoke" }, .{ .max_rss = 3 * GiB });
        inline for (.{ "testing", "accounting" }) |state_machine| {
            build_ci_step(b, step_ci, .{
                "vopr",
                "-Dvopr-state-machine=" ++ state_machine,
                "-Drelease",
                "--",
                options.git_commit,
            }, .{ .max_rss = 3 * GiB });
        }
    }
    if (default or mode == .amqp) {
        // Smoke test the AMQP integration.
        build_ci_script(b, step_ci, options.scripts, &.{
            "amqp",
            "--transfer-count=100",
        });
    }

    if (all or mode == .aof) {
        const aof = b.addSystemCommand(&.{"./.github/ci/test_aof.sh"});
        hide_stderr(aof);
        step_ci.dependOn(&aof.step);
    }

    if (all or mode == .@"devhub-dry-run") {
        build_ci_script(b, step_ci, options.scripts, &.{
            "devhub",
            b.fmt("--sha={s}", .{options.git_commit}),
            "--skip-kcov",
        });
    }
    if (mode == .devhub) {
        build_ci_script(b, step_ci, options.scripts, &.{
            "devhub",
            b.fmt("--sha={s}", .{options.git_commit}),
        });
    }
}

fn build_ci_step(
    b: *std.Build,
    step_ci: *std.Build.Step,
    command: anytype,
    options: struct { max_rss: u64 = 0 },
) void {
    const argv = .{ b.graph.zig_exe, "build" } ++ command;
    const system_command = b.addSystemCommand(&argv);
    const name = std.mem.join(b.allocator, " ", &command) catch @panic("OOM");
    system_command.stdio_limit = .limited(128 * MiB); // Prevent error.StreamTooLong.
    system_command.setName(name);
    system_command.step.max_rss = options.max_rss;
    hide_stderr(system_command);
    step_ci.dependOn(&system_command.step);
}

fn build_ci_script(
    b: *std.Build,
    step_ci: *std.Build.Step,
    scripts: *std.Build.Step.Compile,
    argv: []const []const u8,
) void {
    const run_artifact = b.addRunArtifact(scripts);
    run_artifact.addArgs(argv);
    run_artifact.setEnvironmentVariable("ZIG_EXE", b.graph.zig_exe);
    run_artifact.stdio_limit = .limited(128 * MiB); // Prevent error.StreamTooLong.
    hide_stderr(run_artifact);
    step_ci.dependOn(&run_artifact.step);
}

// Hide step's stderr unless it fails, to prevent zig build ci output being dominated by VOPR logs.
// Sadly, this requires "overriding" Build.Step.Run make function.
fn hide_stderr(run: *std.Build.Step.Run) void {
    const b = run.step.owner;

    run.addCheck(.{ .expect_term = .{ .exited = 0 } });
    run.has_side_effects = true;

    const override = struct {
        var global_map: std.AutoHashMapUnmanaged(usize, std.Build.Step.MakeFn) = .{};

        fn make(step: *std.Build.Step, options: std.Build.Step.MakeOptions) anyerror!void {
            const original = global_map.get(@intFromPtr(step)).?;
            try original(step, options);
            assert(step.result_error_msgs.items.len == 0);
            step.result_stderr = "";
        }
    };

    const original = run.step.makeFn;
    override.global_map.put(b.allocator, @intFromPtr(&run.step), original) catch @panic("OOM");
    run.step.makeFn = &override.make;
}

// Run a tigerbeetle build without running codegen and waiting for llvm
// see <https://github.com/ziglang/zig/commit/5c0181841081170a118d8e50af2a09f5006f59e1>
// how it's supposed to work.
// In short, codegen only runs if zig build sees a dependency on the binary output of
// the step. So we duplicate the build definition so that it doesn't get polluted by
// b.installArtifact.
// TODO(zig): https://github.com/ziglang/zig/issues/18877
fn build_check(
    b: *std.Build,
    step_check: *std.Build.Step,
    options: struct {
        stdx_module: *std.Build.Module,
        vsr_module: *std.Build.Module,
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
    },
) void {
    const tigerbeetle = b.addExecutable(.{
        .name = "tigerbeetle",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/tigerbeetle/main.zig"),
            .target = options.target,
            .optimize = options.mode,
        }),
    });
    tigerbeetle.root_module.addImport("stdx", options.stdx_module);
    tigerbeetle.root_module.addImport("vsr", options.vsr_module);
    step_check.dependOn(&tigerbeetle.step);
}

fn build_conformance(
    b: *std.Build,
    options: struct {
        stdx_module: *std.Build.Module,
        vsr_module: *std.Build.Module,
    },
) *std.Build.Module {
    const conformance_module = b.createModule(.{
        .root_source_file = b.path("src/clients/tests/conformance_test.zig"),
        .target = b.graph.host,
    });
    conformance_module.addImport("stdx", options.stdx_module);
    conformance_module.addImport("vsr", options.vsr_module);
    return conformance_module;
}

fn build_tigerbeetle(
    b: *std.Build,
    steps: struct {
        run: *std.Build.Step,
        install: *std.Build.Step,
    },
    options: struct {
        install_options: InstallOptions,
        stdx_module: *std.Build.Module,
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        llvm_objcopy: ?[]const u8,
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
        multiversion: ?[]const u8,
        multiversion_file: ?[]const u8,
        emit_llvm_ir: bool,
    },
) void {
    const multiversion_file: ?std.Build.LazyPath = if (options.multiversion_file) |path|
        .{ .cwd_relative = path }
    else if (options.multiversion) |version_past|
        fetch_release(b, version_past, options.target, options.mode)
    else
        null;

    const tigerbeetle_bin = if (multiversion_file) |multiversion_lazy_path| bin: {
        assert(!options.emit_llvm_ir);
        break :bin build_tigerbeetle_executable_multiversion(b, .{
            .name = options.install_options.binary_name,
            .stdx_module = options.stdx_module,
            .vsr_module = options.vsr_module,
            .vsr_options = options.vsr_options,
            .llvm_objcopy = options.llvm_objcopy,
            .tigerbeetle_previous = multiversion_lazy_path,
            .target = options.target,
            .mode = options.mode,
        });
    } else bin: {
        const tigerbeetle_exe = build_tigerbeetle_executable(b, .{
            .name = options.install_options.binary_name,
            .vsr_module = options.vsr_module,
            .vsr_options = options.vsr_options,
            .target = options.target,
            .mode = options.mode,
        });
        if (options.emit_llvm_ir) {
            steps.install.dependOn(&b.addInstallBinFile(
                tigerbeetle_exe.getEmittedLlvmIr(),
                b.fmt("{s}.ll", .{options.install_options.binary_name}),
            ).step);
        }
        break :bin tigerbeetle_exe.getEmittedBin();
    };

    const out_filename = if (options.target.result.os.tag == .windows)
        b.fmt("{s}.exe", .{options.install_options.binary_name})
    else
        options.install_options.binary_name;

    steps.install.dependOn(&b.addInstallBinFile(tigerbeetle_bin, out_filename).step);
    // "zig build install" moves the server executable to the root folder:
    if (options.install_options.install_dir) |install_dir| {
        steps.install.dependOn(&b.addInstallFile(
            tigerbeetle_bin,
            b.pathJoin(&.{ install_dir, out_filename }),
        ).step);
    }

    const run_cmd = std.Build.Step.Run.create(b, b.fmt("run {s}", .{
        options.install_options.binary_name,
    }));
    run_cmd.addFileArg(tigerbeetle_bin);
    if (b.args) |args| run_cmd.addArgs(args);
    steps.run.dependOn(&run_cmd.step);
}

fn build_tigerbeetle_executable(b: *std.Build, options: struct {
    name: []const u8,
    vsr_module: *std.Build.Module,
    vsr_options: *std.Build.Step.Options,
    target: std.Build.ResolvedTarget,
    mode: std.builtin.OptimizeMode,
}) *std.Build.Step.Compile {
    const root_module = b.createModule(.{
        .root_source_file = b.path("src/tigerbeetle/main.zig"),
        .target = options.target,
        .optimize = options.mode,
    });
    root_module.addImport("vsr", options.vsr_module);
    root_module.addOptions("vsr_options", options.vsr_options);
    if (options.mode == .ReleaseSafe) strip_root_module(root_module);

    const tigerbeetle = b.addExecutable(.{
        .name = options.name,
        .root_module = root_module,
    });

    return tigerbeetle;
}

fn build_tigerbeetle_executable_multiversion(b: *std.Build, options: struct {
    name: []const u8,
    stdx_module: *std.Build.Module,
    vsr_module: *std.Build.Module,
    vsr_options: *std.Build.Step.Options,
    llvm_objcopy: ?[]const u8,
    tigerbeetle_previous: std.Build.LazyPath,
    target: std.Build.ResolvedTarget,
    mode: std.builtin.OptimizeMode,
}) std.Build.LazyPath {
    // build_multiversion a custom step that would take care of packing several releases into one
    const build_multiversion_exe = b.addExecutable(.{
        .name = "build_multiversion",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/build_multiversion.zig"),
            // Enable aes extensions for vsr.checksum on the host.
            .target = resolve_target(b, null) catch @panic("unsupported host"),
        }),
    });
    build_multiversion_exe.root_module.addImport("stdx", options.stdx_module);
    // Ideally, we should pass `vsr_options` here at runtime. Making them comptime
    // parameters is inelegant, but practical!
    build_multiversion_exe.root_module.addOptions("vsr_options", options.vsr_options);

    const build_multiversion = b.addRunArtifact(build_multiversion_exe);
    if (options.llvm_objcopy) |path| {
        build_multiversion.addArg(b.fmt("--llvm-objcopy={s}", .{path}));
    } else {
        build_multiversion.addPrefixedFileArg("--llvm-objcopy=", fetch_objcopy(b));
    }
    if (options.target.result.os.tag == .macos) {
        build_multiversion.addArg("--target=macos");
        inline for (.{ "x86_64", "aarch64" }, .{ "x86-64", "aarch64" }) |arch, flag| {
            build_multiversion.addPrefixedFileArg(
                "--tigerbeetle-current-" ++ flag ++ "=",
                build_tigerbeetle_executable(b, .{
                    .name = options.name,
                    .vsr_module = options.vsr_module,
                    .vsr_options = options.vsr_options,
                    .target = resolve_target(b, arch ++ "-macos") catch unreachable,
                    .mode = options.mode,
                }).getEmittedBin(),
            );
        }
    } else {
        build_multiversion.addArg(b.fmt("--target={s}-{s}", .{
            @tagName(options.target.result.cpu.arch),
            @tagName(options.target.result.os.tag),
        }));
        build_multiversion.addPrefixedFileArg(
            "--tigerbeetle-current=",
            build_tigerbeetle_executable(b, .{
                .name = options.name,
                .vsr_module = options.vsr_module,
                .vsr_options = options.vsr_options,
                .target = options.target,
                .mode = options.mode,
            }).getEmittedBin(),
        );
    }

    if (options.mode == .Debug) {
        build_multiversion.addArg("--debug");
    }

    build_multiversion.addPrefixedFileArg("--tigerbeetle-past=", options.tigerbeetle_previous);
    build_multiversion.addArg(b.fmt(
        "--tmp={s}",
        .{b.cache_root.join(b.allocator, &.{"tmp"}) catch @panic("OOM")},
    ));
    const basename = if (options.target.result.os.tag == .windows)
        b.fmt("{s}.exe", .{options.name})
    else
        options.name;
    return build_multiversion.addPrefixedOutputFileArg("--output=", basename);
}

fn build_aof(
    b: *std.Build,
    step_aof: *std.Build.Step,
    options: struct {
        stdx_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
    },
) void {
    const aof = b.addExecutable(.{
        .name = "aof",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/aof.zig"),
            .target = options.target,
            .optimize = options.mode,
        }),
    });
    aof.root_module.addImport("stdx", options.stdx_module);
    aof.root_module.addOptions("vsr_options", options.vsr_options);
    const run_cmd = b.addRunArtifact(aof);
    if (b.args) |args| run_cmd.addArgs(args);
    step_aof.dependOn(&run_cmd.step);
}

fn build_test(
    b: *std.Build,
    abi_builder: anytype,
    steps: struct {
        test_unit: *std.Build.Step,
        test_unit_build: *std.Build.Step,
        test_integration: *std.Build.Step,
        test_integration_build: *std.Build.Step,
        test_fmt: *std.Build.Step,
        test_docs: *std.Build.Step,
        @"test": *std.Build.Step,
    },
    options: struct {
        ci: bool,
        scripts: *std.Build.Step.Compile,
        fuzz: *std.Build.Step.Compile,
        llvm_objcopy: ?[]const u8,
        stdx_module: *std.Build.Module,
        tb_client_header: std.Build.LazyPath,
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
        vsr_module_test: *std.Build.Module,
        vsr_options_test: *std.Build.Step.Options,
        tigerbeetle_test: std.Build.LazyPath,
        vortex_options: *std.Build.Step.Options,
    },
) !void {
    const stdx_unit_tests = b.addTest(.{
        .name = "test-stdx",
        .root_module = build_stdx_module(b, .{
            .linux_io_backend = .io_uring,
            .target = options.target,
            .optimize = options.mode,
        }),
        .filters = b.args orelse &.{},
    });

    const unit_tests_module = b.createModule(.{
        .root_source_file = b.path("src/vsr.zig"),
        .target = options.target,
        .optimize = options.mode,
    });
    unit_tests_module.addImport("stdx", options.stdx_module);
    unit_tests_module.addOptions("vsr_options", options.vsr_options_test);
    unit_tests_module.addImport("abi", abi_builder.build_module(b, .{
        .vsr_module = unit_tests_module,
        .stdx_module = options.stdx_module,
    }));
    const unit_tests = b.addTest(.{
        .name = "test-unit",
        .root_module = unit_tests_module,
        .filters = b.args orelse &.{},
    });

    steps.test_unit_build.dependOn(&b.addInstallArtifact(stdx_unit_tests, .{}).step);
    steps.test_unit_build.dependOn(&b.addInstallArtifact(unit_tests, .{}).step);

    const run_stdx_unit_tests = b.addRunArtifact(stdx_unit_tests);
    const run_unit_tests = b.addRunArtifact(unit_tests);
    run_stdx_unit_tests.setEnvironmentVariable("ZIG_EXE", b.graph.zig_exe);
    run_unit_tests.setEnvironmentVariable("ZIG_EXE", b.graph.zig_exe);
    if (b.args != null) { // Don't cache test results if running a specific test.
        run_stdx_unit_tests.has_side_effects = true;
        run_unit_tests.has_side_effects = true;
    }
    steps.test_unit.dependOn(&run_stdx_unit_tests.step);
    steps.test_unit.dependOn(&run_unit_tests.step);

    run_stdx_unit_tests.setCwd(b.path("."));
    run_unit_tests.setCwd(b.path("."));

    build_test_integration(b, .{
        .test_integration = steps.test_integration,
        .test_integration_build = steps.test_integration_build,
    }, .{
        .tb_client_header = options.tb_client_header,
        .llvm_objcopy = options.llvm_objcopy,
        .stdx_module = options.stdx_module,
        .target = options.target,
        .mode = options.mode,
        .vsr_module_test = options.vsr_module_test,
        .vsr_options_test = options.vsr_options_test,
        .tigerbeetle_test = options.tigerbeetle_test,
        .vortex_options = options.vortex_options,
    });

    const run_fmt = b.addFmt(.{ .paths = &.{"."}, .check = true });
    steps.test_fmt.dependOn(&run_fmt.step);

    steps.@"test".dependOn(&run_stdx_unit_tests.step);
    steps.@"test".dependOn(&run_unit_tests.step);
    if (b.args == null) {
        steps.@"test".dependOn(steps.test_integration);
        steps.@"test".dependOn(steps.test_fmt);
    }

    if (options.ci) {
        const run_artifact = b.addRunArtifact(options.fuzz);
        run_artifact.addArgs(&.{"smoke"});
        run_artifact.stdio_limit = .limited(128 * MiB); // Prevent error.StreamTooLong.
        hide_stderr(run_artifact);
        steps.@"test".dependOn(&run_artifact.step);
    }

    if (options.ci and @TypeOf(abi_builder) == *const TigerBeetleABI) {
        const language_matrix: []const []const u8 = &.{
            "dotnet@8.0",
            "go@1.26",
            "rust@1.63",
            "java@temurin-11",
            "node@18.0",
            "python@3.10",
            "ruby@3.3",
        };
        const test_filters: []const []const u8 = if (b.args) |args| args else &.{};

        inline for (language_matrix) |language_version| {
            const at_offset = comptime std.mem.indexOfScalar(u8, language_version, '@').?;
            const language = comptime language_version[0..at_offset];

            const enabled = if (test_filters.len == 0)
                true
            else for (test_filters) |filter| {
                if (std.mem.eql(u8, language, filter)) break true;
            } else false;
            if (enabled) {
                const step_name = "test client " ++ language_version;
                const script_run = std.Build.Step.Run.create(b, step_name);

                const tools = comptime if (std.mem.eql(u8, language, "java"))
                    .{"maven@3.5.0"}
                else
                    .{};
                script_run.addArgs(&(.{ "mise", "exec", language_version } ++ tools ++ .{"--"}));
                script_run.addArtifactArg(options.scripts);
                script_run.addArgs(&.{ "ci", "--language=" ++ language });
                script_run.addPrefixedFileArg("--tigerbeetle=", options.tigerbeetle_test);
                script_run.setEnvironmentVariable("ZIG_EXE", b.graph.zig_exe);
                script_run.setEnvironmentVariable("MISE_FETCH_REMOTE_VERSIONS_TIMEOUT", "20s");
                script_run.setCwd(b.path("."));
                script_run.step.max_rss = 4 * GiB;
                hide_stderr(script_run);

                if (std.mem.eql(u8, language, "python")) {
                    const install_dependencies = b.addSystemCommand(&.{
                        "mise", "exec", language_version, "--",
                        "pip",    "install",      "--quiet", //
                        "pytest", "mypy<=1.18.2",
                    });
                    install_dependencies.setCwd(b.path("."));
                    hide_stderr(install_dependencies);
                    script_run.step.dependOn(&install_dependencies.step);
                }
                if (std.mem.eql(u8, language, "java")) {
                    const install_dependencies = b.addSystemCommand(
                        &.{ "mise", "plugin", "install", "maven" },
                    );
                    install_dependencies.setCwd(b.path("."));
                    hide_stderr(install_dependencies);
                    script_run.step.dependOn(&install_dependencies.step);
                }
                steps.@"test".dependOn(&script_run.step);
            }
        }

        if (test_filters.len == 0) {
            steps.@"test".dependOn(steps.test_docs);
        }
    }
}

fn build_test_integration(
    b: *std.Build,
    steps: struct {
        test_integration: *std.Build.Step,
        test_integration_build: *std.Build.Step,
    },
    options: struct {
        tb_client_header: std.Build.LazyPath,
        llvm_objcopy: ?[]const u8,
        stdx_module: *std.Build.Module,
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
        vsr_module_test: *std.Build.Module,
        vsr_options_test: *std.Build.Step.Options,
        tigerbeetle_test: std.Build.LazyPath,
        vortex_options: *std.Build.Step.Options,
    },
) void {
    const vortex = build_vortex_executable(b, .{
        .stdx_module = options.stdx_module,
        .target = options.target,
        .mode = options.mode,
        .vsr_module_test = options.vsr_module_test,
        .vsr_options_test = options.vsr_options_test,
        .vortex_options = options.vortex_options,
    });
    const vortex_artifact = b.addInstallArtifact(vortex, .{});

    const integration_tests_options = b.addOptions();
    integration_tests_options.addOptionPath("tigerbeetle_exe", options.tigerbeetle_test);
    integration_tests_options.addOptionPath("vortex_exe", vortex_artifact.emitted_bin.?);
    const integration_tests = b.addTest(.{
        .name = "test-integration",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/integration_tests.zig"),
            .target = options.target,
            .optimize = options.mode,
        }),
        .filters = b.args orelse &.{},
    });
    integration_tests.root_module.addImport("stdx", options.stdx_module);
    integration_tests.root_module.addOptions("vsr_options", options.vsr_options_test);
    integration_tests.root_module.addOptions("test_options", integration_tests_options);
    integration_tests.root_module.addOptions("vortex_options", options.vortex_options);
    integration_tests.root_module.addIncludePath(options.tb_client_header.dirname());
    steps.test_integration_build.dependOn(&b.addInstallArtifact(integration_tests, .{}).step);

    const run_integration_tests = b.addRunArtifact(integration_tests);
    if (b.args != null) { // Don't cache test results if running a specific test.
        run_integration_tests.has_side_effects = true;
    }
    run_integration_tests.has_side_effects = true;
    run_integration_tests.setCwd(b.path("."));
    steps.test_integration.dependOn(&run_integration_tests.step);
}

fn build_test_jni(
    b: *std.Build,
    step_test_jni: *std.Build.Step,
    options: struct {
        stdx_module: *std.Build.Module,
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
    },
) !void {
    const java_home = b.graph.environ_map.get("JAVA_HOME") orelse {
        step_test_jni.dependOn(&b.addFail(
            "can't build jni tests tests, JAVA_HOME is not set",
        ).step);
        return;
    };

    // JNI test require JVM to be present, and are _not_ run as a part of `zig build test`.
    // We need libjvm.so both at build time and at a runtime, so use `FailStep` when that is not
    // available.
    const libjvm_path = b.pathJoin(&.{
        java_home,
        if (builtin.os.tag == .windows) "/lib" else "/lib/server",
    });

    const tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/java/src/jni_tests.zig"),
            .target = options.target,
            // TODO(zig): The function `JNI_CreateJavaVM` tries to detect
            // the stack size and causes a SEGV that is handled by Zig's panic handler.
            // https://bugzilla.redhat.com/show_bug.cgi?id=1572811#c7
            //
            // The workaround is to run the tests in "ReleaseFast" mode.
            .optimize = if (builtin.os.tag == .windows) .ReleaseFast else options.mode,
        }),
    });
    tests.root_module.link_libc = true;
    tests.root_module.addImport("stdx", options.stdx_module);

    tests.root_module.linkSystemLibrary("jvm", .{});
    tests.root_module.addLibraryPath(.{ .cwd_relative = libjvm_path });

    switch (builtin.os.tag) {
        .windows => set_windows_dll(b.allocator, java_home),
        .macos => try b.graph.environ_map.put("DYLD_LIBRARY_PATH", libjvm_path),
        .linux => {
            try set_linux_abi(b, tests, libjvm_path);
            try b.graph.environ_map.put("LD_LIBRARY_PATH", libjvm_path);
        },
        else => unreachable,
    }

    step_test_jni.dependOn(&b.addRunArtifact(tests).step);
}

fn set_linux_abi(
    b: *std.Build,
    tests: *std.Build.Step.Compile,
    libjvm_path: []const u8,
) !void {
    assert(builtin.os.tag == .linux);
    // On Linux, detects the abi by calling `ldd` to check if
    // the libjvm.so is linked against libc or musl.
    // It's reasonable to assume that ldd will be present.
    var exit_code: u8 = undefined;
    const stderr_behavior = .ignore;
    const ldd_result = try b.runAllowFail(
        &.{ "ldd", b.pathJoin(&.{ libjvm_path, "libjvm.so" }) },
        &exit_code,
        stderr_behavior,
    );

    if (std.mem.indexOf(u8, ldd_result, "musl") != null) {
        tests.root_module.resolved_target.?.query.abi = .musl;
        tests.root_module.resolved_target.?.result.abi = .musl;
    } else if (std.mem.indexOf(u8, ldd_result, "libc") != null) {
        tests.root_module.resolved_target.?.query.abi = .gnu;
        tests.root_module.resolved_target.?.result.abi = .gnu;
    } else {
        std.log.err("{s}", .{ldd_result});
        return error.JavaAbiUnrecognized;
    }
}

fn build_vopr(
    b: *std.Build,
    steps: struct {
        vopr_build: *std.Build.Step,
        vopr_run: *std.Build.Step,
    },
    options: struct {
        stdx_module: *std.Build.Module,
        vsr_options_test: *std.Build.Step.Options,
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
        print_exe: bool,
        vopr_state_machine: VoprStateMachine,
        vopr_log: VoprLog,
    },
) void {
    const vopr_options = b.addOptions();

    vopr_options.addOption(VoprStateMachine, "state_machine", options.vopr_state_machine);
    vopr_options.addOption(VoprLog, "log", options.vopr_log);

    const vopr = b.addExecutable(.{
        .name = "vopr",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/vopr.zig"),
            .target = options.target,
            // When running without a SEED, default to release.
            .optimize = if (b.args == null) .ReleaseSafe else options.mode,
        }),
    });
    vopr.stack_size = 4 * MiB;
    vopr.root_module.addImport("stdx", options.stdx_module);
    vopr.root_module.addOptions("vsr_options", options.vsr_options_test);
    vopr.root_module.addOptions("vsr_vopr_options", vopr_options);
    // Ensure that we get stack traces even in release builds.
    vopr.root_module.omit_frame_pointer = false;
    steps.vopr_build.dependOn(print_or_install(b, vopr, options.print_exe));

    const run_cmd = b.addRunArtifact(vopr);
    if (b.args) |args| run_cmd.addArgs(args);
    steps.vopr_run.dependOn(&run_cmd.step);
}

fn build_fuzz(
    b: *std.Build,
    steps: struct {
        fuzz: *std.Build.Step,
        fuzz_build: *std.Build.Step,
    },
    options: struct {
        stdx_module: *std.Build.Module,
        vsr_options_test: *std.Build.Step.Options,
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
        print_exe: bool,
    },
) *std.Build.Step.Compile {
    const fuzz_exe = b.addExecutable(.{
        .name = "fuzz",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/fuzz_tests.zig"),
            .target = options.target,
            .optimize = options.mode,
        }),
    });
    fuzz_exe.stack_size = 4 * MiB;
    fuzz_exe.root_module.addImport("stdx", options.stdx_module);
    fuzz_exe.root_module.addOptions("vsr_options", options.vsr_options_test);
    fuzz_exe.root_module.omit_frame_pointer = false;
    steps.fuzz_build.dependOn(print_or_install(b, fuzz_exe, options.print_exe));

    const fuzz_run = b.addRunArtifact(fuzz_exe);
    if (b.args) |args| fuzz_run.addArgs(args);
    steps.fuzz.dependOn(&fuzz_run.step);

    return fuzz_exe;
}

fn build_scripts(
    b: *std.Build,
    steps: struct {
        scripts: *std.Build.Step,
        scripts_build: *std.Build.Step,
    },
    options: struct {
        stdx_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        target: std.Build.ResolvedTarget,
    },
) *std.Build.Step.Compile {
    const scripts_exe = b.addExecutable(.{
        .name = "scripts",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/scripts.zig"),
            .target = options.target,
            .optimize = .Debug,
        }),
    });
    scripts_exe.root_module.addImport("stdx", options.stdx_module);
    scripts_exe.root_module.addOptions("vsr_options", options.vsr_options);
    steps.scripts_build.dependOn(
        &b.addInstallArtifact(scripts_exe, .{}).step,
    );

    const scripts_run = b.addRunArtifact(scripts_exe);
    scripts_run.setEnvironmentVariable("ZIG_EXE", b.graph.zig_exe);
    if (b.args) |args| scripts_run.addArgs(args);
    steps.scripts.dependOn(&scripts_run.step);

    return scripts_exe;
}

fn build_vortex(
    b: *std.Build,
    steps: struct {
        vortex_build: *std.Build.Step,
        vortex_run: *std.Build.Step,
    },
    options: struct {
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
        stdx_module: *std.Build.Module,
        vsr_module_test: *std.Build.Module,
        vsr_options_test: *std.Build.Step.Options,
        vortex_options: *std.Build.Step.Options,
        print_exe: bool,
    },
) void {
    const vortex = build_vortex_executable(b, .{
        .target = options.target,
        .mode = options.mode,
        .stdx_module = options.stdx_module,
        .vsr_module_test = options.vsr_module_test,
        .vsr_options_test = options.vsr_options_test,
        .vortex_options = options.vortex_options,
    });

    const install_step = print_or_install(b, vortex, options.print_exe);
    steps.vortex_build.dependOn(install_step);

    const run_cmd = b.addRunArtifact(vortex);
    if (b.args) |args| run_cmd.addArgs(args);
    steps.vortex_run.dependOn(&run_cmd.step);
}

fn build_vortex_executable(
    b: *std.Build,
    options: struct {
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
        stdx_module: *std.Build.Module,
        vsr_module_test: *std.Build.Module,
        vsr_options_test: *std.Build.Step.Options,
        vortex_options: *std.Build.Step.Options,
    },
) *std.Build.Step.Compile {
    const vortex = b.addExecutable(.{
        .name = "vortex",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/vortex.zig"),
            .omit_frame_pointer = false,
            .target = options.target,
            .optimize = options.mode,
        }),
    });
    vortex.root_module.addImport("stdx", options.stdx_module);
    vortex.root_module.addOptions("vsr_options", options.vsr_options_test);
    vortex.root_module.addOptions("vortex_options", options.vortex_options);
    return vortex;
}

fn build_vortex_options(
    b: *std.Build,
    options: struct {
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
        tigerbeetle_test: std.Build.LazyPath,
        tigerbeetle_next_test: std.Build.LazyPath,
        vortex_driver_zig: std.Build.LazyPath,
    },
) *std.Build.Step.Options {
    const driver_exes = b.allocator.alloc(std.Build.LazyPath, 6) catch @panic("OOM");
    const server_exes = b.allocator.alloc(std.Build.LazyPath, 6) catch @panic("OOM");

    // The "tigerbeetle_next_test" and "tigerbeetle_test" are both builds of the current HEAD's
    // code, but their release numbers differ. This allows us to test upgrading *from* the current
    // release, not just upgrading *to* it.
    // Use the same driver for the "next", since it will be identical anyway.
    server_exes[0] = options.tigerbeetle_next_test;
    driver_exes[0] = options.vortex_driver_zig;

    server_exes[1] = options.tigerbeetle_test;
    driver_exes[1] = options.vortex_driver_zig;

    if (options.target.result.os.tag == .linux) {
        var tags_iterator = release_history(b);
        for (server_exes[2..], driver_exes[2..]) |*server, *driver| {
            const tag = tags_iterator.next().?;
            server.* = fetch_release(b, tag, options.target, options.mode);
            driver.* = fetch_vortex_driver_zig(b, tag, options.target, options.mode);
        }
    }

    // TODO: Debug builds only include 1 extra release. Since Vortex can't detect whether upgrades
    // have accurately finished, it is limited to testing a single upgrade, so we prioritize testing
    // the previous release (skipping past our phony 65535.0.1 release).
    const release_offset, const release_count = blk: {
        // Currently we only publish drivers built for Linux.
        if (options.target.result.os.tag == .linux) {
            break :blk switch (options.mode) {
                .ReleaseSafe => .{ @as(u32, 0), @as(u32, 3) },
                .Debug => .{ 1, 2 },
                else => unreachable,
            };
        } else {
            break :blk .{ 0, 2 };
        }
    };

    const vortex_options = b.addOptions();
    const vortex_dir = b.fmt("vortex/{s}", .{@tagName(options.mode)});
    vortex_options.addOption(u32, "dependencies_count", release_count);
    vortex_options.addOption(
        []const u8,
        "dependencies_path",
        b.getInstallPath(.prefix, vortex_dir),
    );

    const server_exes_select = server_exes[release_offset..][0..release_count];
    const driver_exes_select = driver_exes[release_offset..][0..release_count];
    for (server_exes_select, 0..) |executable, i| {
        const destination = b.fmt("{s}/tigerbeetle-{d}", .{ vortex_dir, i });
        vortex_options.step.dependOn(&b.addInstallFile(executable, destination).step);
    }
    for (driver_exes_select, 0..) |executable, i| {
        const destination = b.fmt("{s}/vortex-driver-zig-{d}", .{ vortex_dir, i });
        vortex_options.step.dependOn(&b.addInstallFile(executable, destination).step);
    }
    return vortex_options;
}

fn release_history(b: *std.Build) std.mem.SplitIterator(u8, .scalar) {
    const tags_string = b.run(&.{
        "git", "-C",       b.path(".").getPath(b),
        "tag",
        // Only list ancestors of the current commit.
        // Use "HEAD^" instead of "HEAD" so that if our current commit is a release commit, we don't
        // include that release, since it is already tigerbeetle-0.
        "--merged", "HEAD^",
        "--sort=-committerdate", // Sort from newest to oldest.
        "--list", "[0-9]*.[0-9]*.[0-9]*", // NB: This is not anchored (^$).
    });
    return std.mem.splitScalar(u8, tags_string, '\n');
}

fn build_vortex_driver_zig(
    b: *std.Build,
    steps: struct {
        vortex_driver_zig_build: *std.Build.Step,
    },
    options: struct {
        tb_client_header: std.Build.LazyPath,
        stdx_module: *std.Build.Module,
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
        print_exe: bool,
    },
) std.Build.LazyPath {
    const tb_client = b.addLibrary(.{
        .name = "tb_client",
        .linkage = .static,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/tigerbeetle/libtb_client.zig"),
            .target = options.target,
            .optimize = options.mode,
        }),
    });
    tb_client.root_module.link_libc = true;
    tb_client.pie = true;
    tb_client.bundle_compiler_rt = true;
    tb_client.root_module.addImport("vsr", options.vsr_module);
    tb_client.root_module.addOptions("vsr_options", options.vsr_options);
    if (options.target.result.os.tag == .windows) {
        tb_client.root_module.linkSystemLibrary("ws2_32", .{});
        tb_client.root_module.linkSystemLibrary("advapi32", .{});
    }

    const vortex_driver = b.addExecutable(.{
        .name = "vortex-driver-zig",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/testing/vortex/zig_driver.zig"),
            .omit_frame_pointer = false,
            .target = options.target,
            .optimize = options.mode,
        }),
    });
    vortex_driver.root_module.link_libc = true;
    vortex_driver.root_module.linkLibrary(tb_client);
    vortex_driver.root_module.addIncludePath(options.tb_client_header.dirname());
    vortex_driver.root_module.addImport("stdx", options.stdx_module);
    vortex_driver.root_module.addImport("vsr", options.vsr_module);

    const install_step = print_or_install(b, vortex_driver, options.print_exe);
    steps.vortex_driver_zig_build.dependOn(install_step);
    return vortex_driver.getEmittedBin();
}

// TigerBeetle clients ship as precompiled binaries and support this closed set of targets:
const Platform = enum {
    @"aarch64-linux-gnu.2.27",
    @"aarch64-linux-musl",
    @"aarch64-macos",
    @"x86_64-linux-gnu.2.27",
    @"x86_64-linux-musl",
    @"x86_64-macos",
    @"x86_64-windows",

    const all: []const Platform = std.enums.values(Platform);

    pub fn target(platform: Platform) []const u8 {
        return @tagName(platform);
    }

    pub fn target_no_glibc_version(platform: Platform) []const u8 {
        if (std.mem.endsWith(u8, platform.target(), "gnu.2.27")) {
            return platform.target()[0 .. platform.target().len - ".2.27".len];
        }
        assert(std.mem.indexOf(u8, platform.target(), "gnu") == null);
        return platform.target();
    }

    pub fn target_resolved(platform: Platform, b: *std.Build) std.Build.ResolvedTarget {
        const query = Query.parse(.{
            .arch_os_abi = platform.target(),
            .cpu_features = platform.cpu_features(),
        }) catch unreachable;
        return b.resolveTargetQuery(query);
    }

    pub fn cpu_features(platform: Platform) []const u8 {
        return switch (platform) {
            .@"aarch64-linux-gnu.2.27",
            .@"aarch64-linux-musl",
            .@"aarch64-macos",
            => "baseline+aes+neon",

            .@"x86_64-linux-gnu.2.27",
            .@"x86_64-linux-musl",
            .@"x86_64-macos",
            .@"x86_64-windows",
            => "x86_64_v3+aes",
        };
    }

    pub fn dotnet_RID(platform: Platform) []const u8 {
        return switch (platform) {
            .@"aarch64-linux-gnu.2.27" => "linux-arm64",
            .@"aarch64-linux-musl" => "linux-musl-arm64",
            .@"aarch64-macos" => "osx-arm64",

            .@"x86_64-linux-gnu.2.27" => "linux-x64",
            .@"x86_64-linux-musl" => "linux-musl-x64",
            .@"x86_64-macos" => "osx-x64",
            .@"x86_64-windows" => "win-x64",
        };
    }

    pub fn go_target(platform: Platform) []const u8 {
        return switch (platform) {
            // Go statically links musl.
            .@"aarch64-linux-gnu.2.27", .@"x86_64-linux-gnu.2.27" => unreachable,
            .@"aarch64-linux-musl" => "aarch64-linux",
            .@"x86_64-linux-musl" => "x86_64-linux",

            .@"aarch64-macos",
            .@"x86_64-macos",
            .@"x86_64-windows",
            => platform.target(),
        };
    }
};

/// Produces a directory with tb_client precompiled as dynamic libraries
/// for all platforms we support. These precompiled libraries are then
/// redistributed with our language clients.
const TBClientPrebuilt = struct {
    header: std.Build.LazyPath,
    per_platform: []PerPlatform,

    const PerPlatform = struct {
        platform: Platform,
        file_name: []const u8,
        lazy_path: std.Build.LazyPath,
    };
};

fn build_tb_client(
    b: *std.Build,
    options: struct {
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        mode: std.builtin.OptimizeMode,
    },
) TBClientPrebuilt {
    var per_platform: std.ArrayList(TBClientPrebuilt.PerPlatform) = .empty;
    for (Platform.all) |platform| {
        const resolved_target = platform.target_resolved(b);

        const root_module = b.createModule(.{
            .root_source_file = b.path("src/tigerbeetle/libtb_client.zig"),
            .target = resolved_target,
            .optimize = options.mode,
        });
        root_module.addImport("vsr", options.vsr_module);
        root_module.addOptions("vsr_options", options.vsr_options);
        if (options.mode == .ReleaseSafe) strip_root_module(root_module);

        const shared_lib = b.addLibrary(.{
            .name = "tb_client",
            .linkage = .dynamic,
            .root_module = root_module,
        });
        shared_lib.root_module.link_libc = true;
        if (resolved_target.result.os.tag == .windows) {
            shared_lib.root_module.linkSystemLibrary("ws2_32", .{});
            shared_lib.root_module.linkSystemLibrary("advapi32", .{});
        }

        per_platform.append(b.allocator, .{
            .platform = platform,
            .file_name = shared_lib.out_filename,
            .lazy_path = shared_lib.getEmittedBin(),
        }) catch @panic("OOM");
    }

    const tb_client_header_generator = b.addExecutable(.{
        .name = "tb_client_header",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/c/tb_client_header.zig"),
            .target = b.graph.host,
        }),
    });
    tb_client_header_generator.root_module.addImport("vsr", options.vsr_module);
    tb_client_header_generator.root_module.addOptions("vsr_options", options.vsr_options);
    const header = Generated.file(b, .{
        .generator = tb_client_header_generator,
        .path = "./src/clients/c/tb_client.h",
    });

    return .{
        .header = header.path,
        .per_platform = per_platform.items,
    };
}

/// Builds a static library by first building an object, then archiving it with `zig ar`. This is
/// useful where (1) we don't want the build machine's full cache path in the archive (see
/// https://github.com/ziglang/zig/issues/18830), e.g., for byte-by-byte reproducible client builds,
/// and (2) to align 8-byte align Mach-O members (Apple's ld rejects them in newer versions).
///
/// `zig ar` uses basenames instead of full paths, aligns it, and `D` zeroes timestamps/uids/modes.
///
/// TODO(Zig): Alignment (2) is fixed in zig 17, so we can remove this part once upgraded.
fn build_static_library(
    b: *std.Build,
    name: []const u8,
    root_module: *std.Build.Module,
) struct {
    object: *std.Build.Step.Compile,
    archive_path: std.Build.LazyPath,
    archive_name: []const u8,
} {
    const object = b.addObject(.{ .name = name, .root_module = root_module });
    object.root_module.link_libc = true;
    object.root_module.pic = true;

    // We can't seem to put compiler_rt into an object (`-fcompiler-rt` with build-obj fails),
    // so build it as its own object like Zig does internally. Maybe related:
    // https://github.com/ziglang/zig/issues/7264
    const compiler_rt = b.addObject(.{ .name = "compiler_rt", .root_module = b.createModule(.{
        .root_source_file = .{ .cwd_relative = b.pathJoin(&.{
            b.graph.zig_lib_directory.path.?,
            "compiler_rt.zig",
        }) },
        .target = object.root_module.resolved_target,
        .optimize = object.root_module.optimize,
        .strip = true,
        .stack_protector = false,
        .pic = true,
    }) });
    compiler_rt.root_module.no_builtin = true;

    const os = object.rootModuleTarget().os.tag;
    const archive_name = switch (os) {
        .windows => b.fmt("{s}.lib", .{name}),
        else => b.fmt("lib{s}.a", .{name}),
    };
    // Note: zig_ar operations and modifiers are single-letter, so we cannot use long forms there.
    // - r (operation): replace or insert files into the archive
    // - c (modifier): do not warn that the archive had to be created (we're creating one!)
    // - s (modifier): create an archive index
    // - D (modifier): use zero for timestamps and modes (important for reproducibility)
    // Besides `D`, the actual effects we want are all inherent to zig ar (no paths, alignment).
    const zig_ar = b.addSystemCommand(&.{ b.graph.zig_exe, "ar", "rcsD", switch (os) {
        .macos => "--format=darwin",
        .windows => "--format=coff",
        else => "--format=gnu",
    } });
    const archive_path = zig_ar.addOutputFileArg(archive_name);

    zig_ar.addFileArg(object.getEmittedBin());
    zig_ar.addFileArg(compiler_rt.getEmittedBin());

    return .{
        .object = object,
        .archive_path = archive_path,
        .archive_name = archive_name,
    };
}

fn build_rust_client(
    b: *std.Build,
    step_clients_rust: *std.Build.Step,
    options: struct {
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        stdx_module: *std.Build.Module,
        conformance_module: *std.Build.Module,
        tb_client_header: std.Build.LazyPath,
        mode: std.builtin.OptimizeMode,
    },
) void {
    // The Rust test suite runs tigerbeetle directly. This ensures it is available.
    step_clients_rust.dependOn(b.getInstallStep());

    // Copy the generated header file to the Rust client assets directory:
    const tb_client_header_copy = Generated.file_copy(b, .{
        .from = options.tb_client_header,
        .path = "./src/clients/rust/assets/tb_client.h",
    });
    step_clients_rust.dependOn(&tb_client_header_copy.step);

    const rust_conformance_generator = b.addExecutable(.{
        .name = "rust_conformance",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/rust/rust_conformance.zig"),
            .target = b.graph.host,
        }),
    });
    rust_conformance_generator.root_module.addImport("stdx", options.stdx_module);
    rust_conformance_generator.root_module.addImport("conformance", options.conformance_module);
    const conformance_tests = Generated.file(b, .{
        .generator = rust_conformance_generator,
        .path = "./src/clients/rust/tests/conformance.rs",
    });
    step_clients_rust.dependOn(&conformance_tests.step);

    const client_files = b.addUpdateSourceFiles();
    step_clients_rust.dependOn(&client_files.step);

    for (Platform.all) |platform| {
        const resolved_target = platform.target_resolved(b);

        const root_module = b.createModule(.{
            .root_source_file = b.path("src/tigerbeetle/libtb_client.zig"),
            .target = resolved_target,
            .optimize = options.mode,
            .stack_protector = false,
        });
        root_module.addImport("vsr", options.vsr_module);
        root_module.addOptions("vsr_options", options.vsr_options);
        if (options.mode == .ReleaseSafe) strip_root_module(root_module);

        const archive = build_static_library(b, "tb_client", root_module);
        client_files.addCopyFileToSource(archive.archive_path, b.pathJoin(&.{
            "src/clients/rust/assets/lib",
            platform.target(),
            archive.archive_name,
        }));
    }

    const rust_bindings_generator = b.addExecutable(.{
        .name = "rust_bindings",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/rust/rust_bindings.zig"),
            .target = b.graph.host,
        }),
    });
    rust_bindings_generator.root_module.addImport("vsr", options.vsr_module);
    rust_bindings_generator.root_module.addOptions("vsr_options", options.vsr_options);
    const bindings = Generated.file(b, .{
        .generator = rust_bindings_generator,
        .path = "./src/clients/rust/src/tb_client.rs",
    });

    step_clients_rust.dependOn(&bindings.step);
}

fn build_go_client(
    b: *std.Build,
    step_clients_go: *std.Build.Step,
    options: struct {
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        stdx_module: *std.Build.Module,
        conformance_module: *std.Build.Module,
        tb_client_header: std.Build.LazyPath,
        mode: std.builtin.OptimizeMode,
    },
) void {
    // Updates the generated header file:
    const tb_client_header_copy = Generated.file_copy(b, .{
        .from = options.tb_client_header,
        .path = "./src/clients/go/native/tb_client.h",
    });

    const go_conformance_generator = b.addExecutable(.{
        .name = "go_conformance",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/go/go_conformance.zig"),
            .target = b.graph.host,
        }),
    });
    go_conformance_generator.root_module.addImport("stdx", options.stdx_module);
    go_conformance_generator.root_module.addImport("conformance", options.conformance_module);
    const conformance_tests = Generated.file(b, .{
        .generator = go_conformance_generator,
        .path = "./src/clients/go/conformance_test.go",
    });
    step_clients_go.dependOn(&conformance_tests.step);

    const go_bindings_generator = b.addExecutable(.{
        .name = "go_bindings",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/go/go_bindings.zig"),
            .target = b.graph.host,
        }),
    });
    go_bindings_generator.root_module.addImport("vsr", options.vsr_module);
    go_bindings_generator.root_module.addOptions("vsr_options", options.vsr_options);
    go_bindings_generator.step.dependOn(&tb_client_header_copy.step);
    const bindings = Generated.file(b, .{
        .generator = go_bindings_generator,
        .path = "./src/clients/go/bindings.go",
    });

    const client_files = b.addUpdateSourceFiles();
    step_clients_go.dependOn(&client_files.step);

    for (Platform.all) |platform| {
        // We don't need the linux-gnu builds.
        if (platform == .@"aarch64-linux-gnu.2.27" or platform == .@"x86_64-linux-gnu.2.27") {
            continue;
        }

        const resolved_target = platform.target_resolved(b);

        const root_module = b.createModule(.{
            .root_source_file = b.path("src/tigerbeetle/libtb_client.zig"),
            .target = resolved_target,
            .optimize = options.mode,
            .stack_protector = false,
        });
        root_module.addImport("vsr", options.vsr_module);
        root_module.addOptions("vsr_options", options.vsr_options);
        if (options.mode == .ReleaseSafe) strip_root_module(root_module);

        const archive = build_static_library(b, "tb_client", root_module);
        archive.object.step.dependOn(&bindings.step);

        const file_name: []const u8, const extension: []const u8 = cut: {
            assert(std.mem.count(u8, archive.archive_name, ".") == 1);
            var it = std.mem.splitScalar(u8, archive.archive_name, '.');
            defer assert(it.next() == null);

            break :cut .{ it.next().?, it.next().? };
        };

        client_files.addCopyFileToSource(
            archive.archive_path,
            b.fmt("src/clients/go/native/{s}_{s}.{s}", .{
                file_name,
                platform.go_target(),
                extension,
            }),
        );
    }
}

fn build_java_client(
    b: *std.Build,
    step_clients_java: *std.Build.Step,
    options: struct {
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        stdx_module: *std.Build.Module,
        conformance_module: *std.Build.Module,
        mode: std.builtin.OptimizeMode,
    },
) void {
    const java_conformance_generator = b.addExecutable(.{
        .name = "java_conformance",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/java/java_conformance.zig"),
            .target = b.graph.host,
        }),
    });
    java_conformance_generator.root_module.addImport("stdx", options.stdx_module);
    java_conformance_generator.root_module.addImport("conformance", options.conformance_module);
    const conformance_tests = Generated.file(b, .{
        .generator = java_conformance_generator,
        .path = "./src/clients/java/src/test/java/com/tigerbeetle/ConformanceTest.java",
    });
    step_clients_java.dependOn(&conformance_tests.step);

    const java_bindings_generator = b.addExecutable(.{
        .name = "java_bindings",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/java/java_bindings.zig"),
            .target = b.graph.host,
        }),
    });
    java_bindings_generator.root_module.addImport("vsr", options.vsr_module);
    java_bindings_generator.root_module.addOptions("vsr_options", options.vsr_options);
    const bindings = Generated.directory(b, .{
        .generator = java_bindings_generator,
        .path = "./src/clients/java/src/main/java/com/tigerbeetle/",
    });

    const client_files = b.addUpdateSourceFiles();
    step_clients_java.dependOn(&client_files.step);

    for (Platform.all) |platform| {
        const resolved_target = platform.target_resolved(b);

        const root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/java/src/client.zig"),
            .target = resolved_target,
            .optimize = options.mode,
        });
        root_module.addImport("stdx", options.stdx_module);
        root_module.addImport("vsr", options.vsr_module);
        root_module.addOptions("vsr_options", options.vsr_options);
        if (options.mode == .ReleaseSafe) strip_root_module(root_module);

        const lib = b.addLibrary(.{
            .name = "tb_jniclient",
            .linkage = .dynamic,
            .root_module = root_module,
        });
        lib.root_module.link_libc = true;
        if (resolved_target.result.os.tag == .windows) {
            lib.root_module.linkSystemLibrary("ws2_32", .{});
            lib.root_module.linkSystemLibrary("advapi32", .{});
        }
        lib.step.dependOn(&bindings.step);

        client_files.addCopyFileToSource(lib.getEmittedBin(), b.pathJoin(&.{
            "src/clients/java/src/main/resources/lib",
            platform.target_no_glibc_version(),
            lib.out_filename,
        }));
    }
}

fn build_dotnet_client(
    b: *std.Build,
    step_clients_dotnet: *std.Build.Step,
    options: struct {
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        stdx_module: *std.Build.Module,
        conformance_module: *std.Build.Module,
        tb_client: TBClientPrebuilt,
        mode: std.builtin.OptimizeMode,
    },
) void {
    const dotnet_conformance_generator = b.addExecutable(.{
        .name = "dotnet_conformance",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/dotnet/dotnet_conformance.zig"),
            .target = b.graph.host,
        }),
    });
    dotnet_conformance_generator.root_module.addImport("stdx", options.stdx_module);
    dotnet_conformance_generator.root_module.addImport("conformance", options.conformance_module);
    const conformance_tests = Generated.file(b, .{
        .generator = dotnet_conformance_generator,
        .path = "./src/clients/dotnet/TigerBeetle.Tests/ConformanceTests.cs",
    });
    step_clients_dotnet.dependOn(&conformance_tests.step);

    const dotnet_bindings_generator = b.addExecutable(.{
        .name = "dotnet_bindings",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/dotnet/dotnet_bindings.zig"),
            .target = b.graph.host,
        }),
    });
    dotnet_bindings_generator.root_module.addImport("vsr", options.vsr_module);
    dotnet_bindings_generator.root_module.addOptions("vsr_options", options.vsr_options);
    const bindings = Generated.file(b, .{
        .generator = dotnet_bindings_generator,
        .path = "./src/clients/dotnet/TigerBeetle/Bindings.cs",
    });

    step_clients_dotnet.dependOn(&bindings.step);
    const client_files = b.addUpdateSourceFiles();
    step_clients_dotnet.dependOn(&client_files.step);
    for (options.tb_client.per_platform) |platform| {
        client_files.addCopyFileToSource(platform.lazy_path, b.pathJoin(&.{
            "src/clients/dotnet/TigerBeetle/runtimes",
            platform.platform.dotnet_RID(),
            "native",
            platform.file_name,
        }));
    }
}

fn build_node_client(
    b: *std.Build,
    step_clients_node: *std.Build.Step,
    options: struct {
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        stdx_module: *std.Build.Module,
        conformance_module: *std.Build.Module,
        mode: std.builtin.OptimizeMode,
    },
) void {
    const node_conformance_generator = b.addExecutable(.{
        .name = "node_conformance",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/node/node_conformance.zig"),
            .target = b.graph.host,
        }),
    });
    node_conformance_generator.root_module.addImport("stdx", options.stdx_module);
    node_conformance_generator.root_module.addImport("conformance", options.conformance_module);
    const conformance_tests = Generated.file(b, .{
        .generator = node_conformance_generator,
        .path = "./src/clients/node/src/conformance_test.ts",
    });
    step_clients_node.dependOn(&conformance_tests.step);

    const node_bindings_generator = b.addExecutable(.{
        .name = "node_bindings",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/node/node_bindings.zig"),
            .target = b.graph.host,
        }),
    });
    node_bindings_generator.root_module.addImport("vsr", options.vsr_module);
    node_bindings_generator.root_module.addOptions("vsr_options", options.vsr_options);
    const bindings = Generated.file(b, .{
        .generator = node_bindings_generator,
        .path = "./src/clients/node/src/bindings.ts",
    });

    const client_files = b.addUpdateSourceFiles();
    step_clients_node.dependOn(&client_files.step);

    // Run `npm install` to get access to node headers.
    var npm_install = b.addRunArtifact(b.addExecutable(.{
        .name = "npm-install",
        .root_module = b.createModule(.{
            .root_source_file = b.path("./src/build/npm_install.zig"),
            .target = b.graph.host,
        }),
    }));
    npm_install.cwd = b.path("./src/clients/node");

    // For windows, compile a set of all symbols that could be exported by node and write it to a
    // `.def` file for `zig dlltool` to generate a `.lib` file from.
    var write_def_file = b.addSystemCommand(&.{
        "node", "--eval",
        \\const headers = require('node-api-headers')
        \\
        \\const allSymbols = new Set()
        \\for (const ver of Object.values(headers.symbols)) {
        \\    for (const sym of ver.node_api_symbols) {
        \\        allSymbols.add(sym)
        \\    }
        \\    for (const sym of ver.js_native_api_symbols) {
        \\        allSymbols.add(sym)
        \\    }
        \\}
        \\
        \\process.stdout.write('EXPORTS\n    ' + Array.from(allSymbols).join('\n    '))
    });
    write_def_file.cwd = b.path("./src/clients/node");
    write_def_file.step.dependOn(&npm_install.step);

    var run_dll_tool = b.addSystemCommand(&.{
        b.graph.zig_exe, "dlltool",
        "-m",            "i386:x86-64",
        "-D",            "node.exe",
        "-l",            "node.lib",
        "-d",
    });
    run_dll_tool.addFileArg(write_def_file.captureStdOut(.{}));
    run_dll_tool.cwd = b.path("./src/clients/node");

    for (Platform.all) |platform| {
        const resolved_target = platform.target_resolved(b);

        const root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/node/node.zig"),
            .target = resolved_target,
            .optimize = options.mode,
        });
        root_module.addImport("vsr", options.vsr_module);
        root_module.addOptions("vsr_options", options.vsr_options);
        if (options.mode == .ReleaseSafe) strip_root_module(root_module);

        const lib = b.addLibrary(.{
            .name = "tb_nodeclient",
            .linkage = .dynamic,
            .root_module = root_module,
        });
        lib.root_module.link_libc = true;

        lib.step.dependOn(&npm_install.step);
        lib.root_module.addSystemIncludePath(
            b.path("src/clients/node/node_modules/node-api-headers/include"),
        );
        lib.linker_allow_shlib_undefined = true;

        if (resolved_target.result.os.tag == .windows) {
            lib.root_module.linkSystemLibrary("ws2_32", .{});
            lib.root_module.linkSystemLibrary("advapi32", .{});

            lib.step.dependOn(&run_dll_tool.step);
            lib.root_module.addLibraryPath(b.path("src/clients/node"));
            lib.root_module.linkSystemLibrary("node", .{});
        }

        lib.step.dependOn(&bindings.step);
        client_files.addCopyFileToSource(lib.getEmittedBin(), b.pathJoin(&.{
            "src/clients/node/dist/bin",
            platform.target_no_glibc_version(),
            "client.node",
        }));
    }
}

fn build_python_client(
    b: *std.Build,
    step_clients_python: *std.Build.Step,
    options: struct {
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        stdx_module: *std.Build.Module,
        conformance_module: *std.Build.Module,
        tb_client: TBClientPrebuilt,
        mode: std.builtin.OptimizeMode,
    },
) void {
    const python_conformance_generator = b.addExecutable(.{
        .name = "python_conformance",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/python/python_conformance.zig"),
            .target = b.graph.host,
        }),
    });
    python_conformance_generator.root_module.addImport("stdx", options.stdx_module);
    python_conformance_generator.root_module.addImport(
        "conformance",
        options.conformance_module,
    );
    const conformance_tests = Generated.file(b, .{
        .generator = python_conformance_generator,
        .path = "./src/clients/python/tests/test_conformance.py",
    });
    step_clients_python.dependOn(&conformance_tests.step);

    const python_bindings_generator = b.addExecutable(.{
        .name = "python_bindings",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/python/python_bindings.zig"),
            .target = b.graph.host,
        }),
    });
    python_bindings_generator.root_module.addImport("vsr", options.vsr_module);
    python_bindings_generator.root_module.addOptions("vsr_options", options.vsr_options);
    const bindings = Generated.file(b, .{
        .generator = python_bindings_generator,
        .path = "./src/clients/python/src/tigerbeetle/bindings.py",
    });
    step_clients_python.dependOn(&bindings.step);

    const client_files = b.addUpdateSourceFiles();
    step_clients_python.dependOn(&client_files.step);
    for (options.tb_client.per_platform) |platform| {
        client_files.addCopyFileToSource(platform.lazy_path, b.pathJoin(&.{
            "src/clients/python/src/tigerbeetle/lib",
            platform.platform.target(),
            platform.file_name,
        }));
    }
}

fn build_ruby_client(
    b: *std.Build,
    step_clients_ruby: *std.Build.Step,
    options: struct {
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        stdx_module: *std.Build.Module,
        conformance_module: *std.Build.Module,
        tb_client_header: std.Build.LazyPath,
        tb_client: TBClientPrebuilt,
        mode: std.builtin.OptimizeMode,
    },
) void {
    const ruby_conformance_generator = b.addExecutable(.{
        .name = "ruby_conformance",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/ruby/ruby_conformance.zig"),
            .target = b.graph.host,
        }),
    });
    ruby_conformance_generator.root_module.addImport("stdx", options.stdx_module);
    ruby_conformance_generator.root_module.addImport("conformance", options.conformance_module);
    const conformance_tests = Generated.file(b, .{
        .generator = ruby_conformance_generator,
        .path = "./src/clients/ruby/tests/integration/test_conformance.rb",
    });
    step_clients_ruby.dependOn(&conformance_tests.step);

    // Ruby bindings for flags, structs, etc.
    step_clients_ruby.dependOn(&build_ruby_client_generate(b, .ruby, .{
        .path = "./src/clients/ruby/src/tigerbeetle/bindings.rb",
        .vsr_module = options.vsr_module,
        .vsr_options = options.vsr_options,
    }).step);

    // Serializer/deserializer code for Ruby C extension
    step_clients_ruby.dependOn(&build_ruby_client_generate(b, .c_header, .{
        .path = "./src/clients/ruby/src/ext/tigerbeetle/rb_tb_gen.h",
        .vsr_module = options.vsr_module,
        .vsr_options = options.vsr_options,
    }).step);

    // Ruby types
    step_clients_ruby.dependOn(&build_ruby_client_generate(b, .rbs, .{
        .path = "./src/clients/ruby/sig/tigerbeetle.rbs",
        .vsr_module = options.vsr_module,
        .vsr_options = options.vsr_options,
    }).step);

    const tb_client_header_copy = Generated.file_copy(b, .{
        .from = options.tb_client_header,
        .path = "./src/clients/ruby/src/ext/tigerbeetle/tb_client.h",
    });
    step_clients_ruby.dependOn(&tb_client_header_copy.step);

    const client_files = b.addUpdateSourceFiles();
    step_clients_ruby.dependOn(&client_files.step);
    for (options.tb_client.per_platform) |platform| {
        client_files.addCopyFileToSource(platform.lazy_path, b.pathJoin(&.{
            "src/clients/ruby/src/ext/tigerbeetle/lib",
            platform.platform.target(),
            platform.file_name,
        }));
    }
}

fn build_ruby_client_generate(
    b: *std.Build,
    what: enum { ruby, rbs, c_header },
    options: struct {
        path: []const u8,
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
    },
) *Generated {
    const ruby_bindings_options = b.addOptions();
    ruby_bindings_options.addOption([]const u8, "output", @tagName(what));
    const generator = b.addExecutable(.{
        .name = "ruby_bindings",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clients/ruby/ruby_bindings.zig"),
            .target = b.graph.host,
        }),
    });
    generator.root_module.addImport("vsr", options.vsr_module);
    generator.root_module.addOptions("vsr_options", options.vsr_options);
    generator.root_module.addOptions("ruby_bindings_options", ruby_bindings_options);
    return Generated.file(b, .{
        .generator = generator,
        .path = options.path,
    });
}

fn build_c_client(
    b: *std.Build,
    step_clients_c: *std.Build.Step,
    options: struct {
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        tb_client_header: std.Build.LazyPath,
        mode: std.builtin.OptimizeMode,
    },
) void {
    options.tb_client_header.addStepDependencies(step_clients_c);

    const client_files = b.addUpdateSourceFiles();
    step_clients_c.dependOn(&client_files.step);

    for (Platform.all) |platform| {
        const resolved_target = platform.target_resolved(b);

        const root_module = b.createModule(.{
            .root_source_file = b.path("src/tigerbeetle/libtb_client.zig"),
            .target = resolved_target,
            .optimize = options.mode,
        });
        root_module.addImport("vsr", options.vsr_module);
        root_module.addOptions("vsr_options", options.vsr_options);
        if (options.mode == .ReleaseSafe) strip_root_module(root_module);

        const shared_lib = b.addLibrary(.{
            .name = "tb_client",
            .linkage = .dynamic,
            .root_module = root_module,
        });

        const static_lib = b.addLibrary(.{
            .name = "tb_client",
            .linkage = .static,
            .root_module = root_module,
        });
        static_lib.bundle_compiler_rt = true;
        static_lib.root_module.pic = true;

        for ([_]*std.Build.Step.Compile{ shared_lib, static_lib }) |lib| {
            lib.root_module.link_libc = true;
            if (resolved_target.result.os.tag == .windows) {
                lib.root_module.linkSystemLibrary("ws2_32", .{});
                lib.root_module.linkSystemLibrary("advapi32", .{});
            }

            client_files.addCopyFileToSource(lib.getEmittedBin(), b.pathJoin(&.{
                "src/clients/c/lib",
                platform.target(),
                lib.out_filename,
            }));
        }
    }
}

fn build_clients_c_sample(
    b: *std.Build,
    step_clients_c_sample: *std.Build.Step,
    options: struct {
        vsr_module: *std.Build.Module,
        vsr_options: *std.Build.Step.Options,
        target: std.Build.ResolvedTarget,
        mode: std.builtin.OptimizeMode,
    },
) void {
    const static_lib = b.addLibrary(.{
        .name = "tb_client",
        .linkage = .static,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/tigerbeetle/libtb_client.zig"),
            .target = options.target,
            .optimize = options.mode,
        }),
    });
    static_lib.root_module.link_libc = true;
    static_lib.pie = true;
    static_lib.bundle_compiler_rt = true;
    static_lib.root_module.addImport("vsr", options.vsr_module);
    static_lib.root_module.addOptions("vsr_options", options.vsr_options);
    step_clients_c_sample.dependOn(&static_lib.step);

    const sample = b.addExecutable(.{
        .name = "c_sample",
        .root_module = b.createModule(.{
            .target = options.target,
            .optimize = options.mode,
        }),
    });
    sample.root_module.addCSourceFile(.{
        .file = b.path("src/clients/c/samples/main.c"),
    });
    sample.root_module.linkLibrary(static_lib);
    sample.root_module.link_libc = true;

    if (options.target.result.os.tag == .windows) {
        static_lib.root_module.linkSystemLibrary("ws2_32", .{});
        static_lib.root_module.linkSystemLibrary("advapi32", .{});

        // TODO: Illegal instruction on Windows:
        sample.root_module.sanitize_c = .off;
    }

    const install_step = b.addInstallArtifact(sample, .{});
    step_clients_c_sample.dependOn(&install_step.step);
}

fn strip_root_module(root_module: *std.Build.Module) void {
    root_module.strip = true;
    // Ensure that we get stack traces even in release builds.
    root_module.omit_frame_pointer = false;
    root_module.unwind_tables = .none;
}

/// Set the JVM DLL directory on Windows.
fn set_windows_dll(allocator: std.mem.Allocator, java_home: []const u8) void {
    comptime assert(builtin.os.tag == .windows);

    const java_bin_path = std.fs.path.joinZ(
        allocator,
        &.{ java_home, "\\bin" },
    ) catch unreachable;
    _ = SetDllDirectoryA(java_bin_path);

    const java_bin_server_path = std.fs.path.joinZ(
        allocator,
        &.{ java_home, "\\bin\\server" },
    ) catch unreachable;
    _ = SetDllDirectoryA(java_bin_server_path);
}

extern "kernel32" fn SetDllDirectoryA(path: [*:0]const u8) callconv(.c) std.os.windows.BOOL;

fn print_or_install(b: *std.Build, compile: *std.Build.Step.Compile, print: bool) *std.Build.Step {
    const PrintStep = struct {
        step: std.Build.Step,
        compile: *std.Build.Step.Compile,

        fn make(step: *std.Build.Step, _: std.Build.Step.MakeOptions) !void {
            const print_step: *@This() = @fieldParentPtr("step", step);
            const path = print_step.compile.getEmittedBin().getPath2(step.owner, step);
            try std.Io.File.stdout().writeStreamingAll(step.owner.graph.io, path);
            try std.Io.File.stdout().writeStreamingAll(step.owner.graph.io, "\n");
        }
    };

    if (print) {
        const print_step = b.allocator.create(PrintStep) catch @panic("OOM");
        print_step.* = .{
            .step = std.Build.Step.init(.{
                .id = .custom,
                .name = "print exe",
                .owner = b,
                .makeFn = PrintStep.make,
            }),
            .compile = compile,
        };
        print_step.step.dependOn(&print_step.compile.step);
        return &print_step.step;
    } else {
        return &b.addInstallArtifact(compile, .{}).step;
    }
}

/// Code generation for files which must also be committed to the repository.
///
/// Runs the generator program to produce a file or a directory and copies the result to the
/// destination directory within the source tree.
///
/// On CI (when CI env var is set), the files are not updated, and merely checked for freshness.
const Generated = struct {
    step: std.Build.Step,
    path: std.Build.LazyPath,

    destination: []const u8,
    generated_file: std.Build.GeneratedFile,
    source: std.Build.LazyPath,
    mode: enum { file, directory },

    /// The `generator` program prints the file to stdout.
    pub fn file(b: *std.Build, options: struct {
        generator: *std.Build.Step.Compile,
        path: []const u8,
    }) *Generated {
        return create(b, options.path, .{
            .file = options.generator,
        });
    }

    pub fn file_copy(b: *std.Build, options: struct {
        from: std.Build.LazyPath,
        path: []const u8,
    }) *Generated {
        return create(b, options.path, .{
            .copy = options.from,
        });
    }

    /// The `generator` program creates several files in the output directory, which is passed in
    /// as an argument.
    ///
    /// NB: there's no check that there aren't extra file at the destination. In other words, this
    /// API can be used for mixing generated and hand-written files in a single directory.
    pub fn directory(b: *std.Build, options: struct {
        generator: *std.Build.Step.Compile,
        path: []const u8,
    }) *Generated {
        return create(b, options.path, .{
            .directory = options.generator,
        });
    }

    fn create(b: *std.Build, destination: []const u8, generator: union(enum) {
        file: *std.Build.Step.Compile,
        directory: *std.Build.Step.Compile,
        copy: std.Build.LazyPath,
    }) *Generated {
        assert(std.mem.startsWith(u8, destination, "./src"));
        const result = b.allocator.create(Generated) catch @panic("OOM");
        result.* = .{
            .step = std.Build.Step.init(.{
                .id = .custom,
                .name = b.fmt("generate {s}", .{std.fs.path.basename(destination)}),
                .owner = b,
                .makeFn = make,
            }),
            .path = .{ .generated = .{ .file = &result.generated_file } },

            .destination = destination,
            .generated_file = .{ .step = &result.step },
            .source = switch (generator) {
                .file => |compile| b.addRunArtifact(compile).captureStdOut(.{}),
                .directory => |compile| b.addRunArtifact(compile).addOutputDirectoryArg("out"),
                .copy => |lazy_path| lazy_path,
            },
            .mode = switch (generator) {
                .file, .copy => .file,
                .directory => .directory,
            },
        };
        result.source.addStepDependencies(&result.step);

        return result;
    }

    fn make(step: *std.Build.Step, _: std.Build.Step.MakeOptions) !void {
        const b = step.owner;
        const generated: *Generated = @fieldParentPtr("step", step);
        const ci = b.graph.environ_map.contains("CI");
        const source_path = generated.source.getPath2(b, step);

        if (ci) {
            const fresh = switch (generated.mode) {
                .file => file_fresh(b, source_path, generated.destination),
                .directory => directory_fresh(b, source_path, generated.destination),
            } catch |err| {
                return step.fail("unable to check '{s}': {s}", .{
                    generated.destination, @errorName(err),
                });
            };

            if (!fresh) {
                return step.fail("file '{s}' is outdated", .{
                    generated.destination,
                });
            }
            step.result_cached = true;
        } else {
            const prev = switch (generated.mode) {
                .file => file_update(b, source_path, generated.destination),
                .directory => directory_update(b, source_path, generated.destination),
            } catch |err| {
                return step.fail("unable to update '{s}': {s}", .{
                    generated.destination, @errorName(err),
                });
            };
            step.result_cached = prev == .fresh;
        }

        generated.generated_file.path = b.pathFromRoot(generated.destination);
    }

    fn file_fresh(
        b: *std.Build,
        source_path: []const u8,
        target_path: []const u8,
    ) !bool {
        const want = try std.Io.Dir.cwd().readFileAlloc(
            b.graph.io,
            source_path,
            b.allocator,
            .unlimited,
        );
        defer b.allocator.free(want);

        const got = b.build_root.handle.readFileAlloc(
            b.graph.io,
            target_path,
            b.allocator,
            .unlimited,
        ) catch return false;
        defer b.allocator.free(got);

        return std.mem.eql(u8, want, got);
    }

    fn file_update(
        b: *std.Build,
        source_path: []const u8,
        target_path: []const u8,
    ) !std.Io.Dir.PrevStatus {
        return std.Io.Dir.updateFile(
            std.Io.Dir.cwd(),
            b.graph.io,
            source_path,
            b.build_root.handle,
            target_path,
            .{},
        );
    }

    fn directory_fresh(
        b: *std.Build,
        source_path: []const u8,
        target_path: []const u8,
    ) !bool {
        var source_dir = try std.Io.Dir.cwd().openDir(
            b.graph.io,
            source_path,
            .{ .iterate = true },
        );
        defer source_dir.close(b.graph.io);

        var target_dir = b.build_root.handle.openDir(
            b.graph.io,
            target_path,
            .{},
        ) catch return false;
        defer target_dir.close(b.graph.io);

        var source_iter = source_dir.iterate();
        while (try source_iter.next(b.graph.io)) |entry| {
            assert(entry.kind == .file);
            const want = try source_dir.readFileAlloc(
                b.graph.io,
                entry.name,
                b.allocator,
                .unlimited,
            );
            defer b.allocator.free(want);

            const got = target_dir.readFileAlloc(
                b.graph.io,
                entry.name,
                b.allocator,
                .unlimited,
            ) catch return false;
            defer b.allocator.free(got);

            if (!std.mem.eql(u8, want, got)) return false;
        }

        return true;
    }

    fn directory_update(
        b: *std.Build,
        source_path: []const u8,
        target_path: []const u8,
    ) !std.Io.Dir.PrevStatus {
        var result: std.Io.Dir.PrevStatus = .fresh;
        var source_dir = try std.Io.Dir.cwd().openDir(
            b.graph.io,
            source_path,
            .{ .iterate = true },
        );
        defer source_dir.close(b.graph.io);

        var target_dir = try b.build_root.handle.createDirPathOpen(b.graph.io, target_path, .{});
        defer target_dir.close(b.graph.io);

        var source_iter = source_dir.iterate();
        while (try source_iter.next(b.graph.io)) |entry| {
            assert(entry.kind == .file);
            const status = try std.Io.Dir.updateFile(
                source_dir,
                b.graph.io,
                entry.name,
                target_dir,
                entry.name,
                .{},
            );
            if (status == .stale) result = .stale;
        }

        return result;
    }
};

// Use 'zig fetch' to download and unpack the specified URL, optionally verifying the checksum.
fn fetch(b: *std.Build, options: struct {
    url: []const u8,
    file_name: []const u8,
    hash: ?[]const u8,
}) std.Build.LazyPath {
    const fetch_step = b.addRunArtifact(b.addExecutable(.{
        .name = "fetch",
        .root_module = b.createModule(.{
            .root_source_file = b.path("./src/build/fetch.zig"),
            .target = b.graph.host,
        }),
    }));
    fetch_step.setName(b.fmt("fetch {s}", .{options.url}));
    fetch_step.setCwd(b.path("."));

    fetch_step.addArgs(&.{
        b.graph.zig_exe,
        b.graph.global_cache_root.path orelse ".",
        options.url,
        options.file_name,
    });
    const result = fetch_step.addOutputFileArg(options.file_name);
    if (options.hash) |hash| fetch_step.addArg(hash);

    return result;
}

fn fetch_release(
    b: *std.Build,
    version_or_latest: []const u8,
    target: std.Build.ResolvedTarget,
    mode: std.builtin.OptimizeMode,
) std.Build.LazyPath {
    const release_slug = if (std.mem.eql(u8, version_or_latest, "latest"))
        "latest/download"
    else
        b.fmt("download/{s}", .{version_or_latest});

    const arch = if (target.result.os.tag == .macos)
        "universal"
    else switch (target.result.cpu.arch) {
        .x86_64 => "x86_64",
        .aarch64 => "aarch64",
        else => @panic("unsupported CPU"),
    };

    const os = switch (target.result.os.tag) {
        .windows => "windows",
        .linux => "linux",
        .macos => "macos",
        else => @panic("unsupported OS"),
    };

    const debug = switch (mode) {
        .ReleaseSafe => "",
        .Debug => "-debug",
        else => @panic("unsupported mode"),
    };

    const url = b.fmt(
        "https://github.com/tigerbeetle/tigerbeetle" ++
            "/releases/{s}/tigerbeetle-{s}-{s}{s}.zip",
        .{ release_slug, arch, os, debug },
    );

    return fetch(b, .{
        .url = url,
        .file_name = if (target.result.os.tag == .windows) "tigerbeetle.exe" else "tigerbeetle",
        .hash = null,
    });
}

fn fetch_vortex_driver_zig(
    b: *std.Build,
    version: []const u8,
    target: std.Build.ResolvedTarget,
    mode: std.builtin.OptimizeMode,
) std.Build.LazyPath {
    assert(target.result.os.tag == .linux);
    _ = mode;

    const arch = switch (target.result.cpu.arch) {
        .x86_64 => "x86_64",
        .aarch64 => "aarch64",
        else => @panic("unsupported CPU"),
    };

    const url = b.fmt(
        "https://github.com/tigerbeetle/tigerbeetle" ++
            "/releases/download/{s}/vortex-driver-zig-{s}-linux.zip",
        .{ version, arch },
    );
    return fetch(b, .{ .url = url, .file_name = "vortex-driver-zig", .hash = null });
}

// Downloads a pre-build llvm-objcopy from <https://github.com/tigerbeetle/dependencies>.
fn fetch_objcopy(b: *std.Build) std.Build.LazyPath {
    switch (b.graph.host.result.os.tag) {
        .linux => {
            switch (b.graph.host.result.cpu.arch) {
                .x86_64 => {
                    return fetch(b, .{
                        .url = "https://github.com/tigerbeetle/dependencies/releases/download/" ++
                            "18.1.8/llvm-objcopy-x86_64-linux.zip",
                        .file_name = "llvm-objcopy",
                        .hash = "N-V-__8AAFCWcgAxBPUOMe_uJrFGfQ2Ri_SsbNp77pPYZdAe",
                    });
                },
                .aarch64 => {
                    return fetch(b, .{
                        .url = "https://github.com/tigerbeetle/dependencies/releases/download/" ++
                            "18.1.8/llvm-objcopy-aarch64-linux.zip",
                        .file_name = "llvm-objcopy",
                        .hash = "N-V-__8AAIgJcQAG--KvT2zb1yNrlRtNEo3pW3aIgoppmbT-",
                    });
                },
                else => @panic("unsupported arch"),
            }
        },
        .windows => {
            assert(b.graph.host.result.cpu.arch == .x86_64);
            return fetch(b, .{
                .url = "https://github.com/tigerbeetle/dependencies/releases/download/" ++
                    "18.1.8/llvm-objcopy-x86_64-windows.zip",
                .file_name = "llvm-objcopy.exe",
                .hash = "N-V-__8AAADuPABpdHRgl3oetSEQ6yq8i5kq9XJC73JDFtMH",
            });
        },
        .macos => {
            // TODO: this assert triggers, but the macOS tests on x86_64 work...?
            // assert(b.graph.host.result.cpu.arch == .aarch64);
            return fetch(b, .{
                .url = "https://github.com/tigerbeetle/dependencies/releases/download/" ++
                    "18.1.8/llvm-objcopy-aarch64-macos.zip",
                .file_name = "llvm-objcopy",
                .hash = "N-V-__8AAFAsVgArdRpU50gjJhqaAUSXsTemKo2A9rCaewUV",
            });
        },
        else => @panic("unsupported host"),
    }
}

const MiB = 1 << 20;
const GiB = 1 << 30;
