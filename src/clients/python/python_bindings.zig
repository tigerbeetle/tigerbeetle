const std = @import("std");
const vsr = @import("vsr");
const exports = vsr.tb_client.exports;
const assert = std.debug.assert;
const stdx = vsr.stdx;
const SourceCodePrinter = stdx.SourceCodePrinter;

const tb = vsr.tigerbeetle;

/// VSR type mappings: these will always be the same regardless of state machine.
const mappings_vsr = .{
    .{ exports.tb_operation, "Operation" },
    .{ exports.tb_batch_status, "BatchStatus" },
    .{ exports.tb_batch_t, "Batch" },
    .{ exports.tb_client_t, "Client" },
    .{ exports.tb_init_status, "InitStatus" },
    .{ exports.tb_client_status, "ClientStatus" },
    .{ exports.tb_log_level, "LogLevel" },
    .{ exports.tb_register_log_callback_status, "RegisterLogCallbackStatus" },
};

/// State machine specific mappings: in future, these should be pulled automatically from the state
/// machine.
const mappings_state_machine = .{
    .{ tb.AccountFlags, "AccountFlags" },
    .{ tb.TransferFlags, "TransferFlags" },
    .{ tb.AccountFilterFlags, "AccountFilterFlags" },
    .{ tb.QueryFilterFlags, "QueryFilterFlags" },
    .{ tb.Account, "Account" },
    .{ tb.Transfer, "Transfer" },
    .{ tb.CreateAccountStatus, "CreateAccountStatus" },
    .{ tb.CreateTransferStatus, "CreateTransferStatus" },
    .{ tb.CreateAccountResult, "CreateAccountResult" },
    .{ tb.CreateTransferResult, "CreateTransferResult" },
    .{ tb.AccountFilter, "AccountFilter" },
    .{ tb.AccountBalance, "AccountBalance" },
    .{ tb.QueryFilter, "QueryFilter" },
};

const mappings_all = mappings_vsr ++ mappings_state_machine;

fn mapping_name_from_type(mappings: anytype, Type: type) ?[]const u8 {
    comptime for (mappings) |mapping| {
        const ZigType, const python_name = mapping;

        if (Type == ZigType) {
            return python_name;
        }
    };
    return null;
}

/// Resolves a Zig Type into a string representing the name of a corresponding Python ctype. This
/// resolves both VSR and state machine specific mappings, as both are needed when interfacing via
/// FFI.
fn zig_to_ctype(comptime Type: type) []const u8 {
    switch (@typeInfo(Type)) {
        .array => |info| {
            return std.fmt.comptimePrint("{s} * {d}", .{
                comptime zig_to_ctype(info.child),
                info.len,
            });
        },
        .@"enum" => |info| return zig_to_ctype(info.tag_type),
        .@"struct" => return zig_to_ctype(std.meta.Int(.unsigned, @bitSizeOf(Type))),
        .bool => return "ctypes.c_bool",
        .int => |info| {
            assert(info.signedness == .unsigned);
            return switch (info.bits) {
                8 => "ctypes.c_uint8",
                16 => "ctypes.c_uint16",
                32 => "ctypes.c_uint32",
                64 => "ctypes.c_uint64",
                128 => "c_uint128",
                else => @compileError("invalid int type"),
            };
        },
        .optional => |info| switch (@typeInfo(info.child)) {
            .pointer => return zig_to_ctype(info.child),
            else => @compileError("Unsupported optional type: " ++ @typeName(Type)),
        },
        .pointer => |info| {
            assert(info.size == .one);
            assert(!info.is_allowzero);

            if (info.child == anyopaque) {
                return "ctypes.c_void_p";
            }

            return comptime "ctypes.POINTER(C" ++
                mapping_name_from_type(mappings_all, info.child).? ++
                ")";
        },
        .void => return "None",
        else => @compileError("Unhandled type: " ++ @typeName(Type)),
    }
}

/// Resolves a state machine type, or the type of one of its fields, into its Python type name.
fn zig_to_python(comptime Type: type) []const u8 {
    switch (@typeInfo(Type)) {
        .@"enum" => return comptime mapping_name_from_type(mappings_state_machine, Type).?,
        .array => |info| {
            return std.fmt.comptimePrint("{s}[{d}]", .{
                comptime zig_to_python(info.child),
                info.len,
            });
        },
        .@"struct" => return comptime mapping_name_from_type(mappings_state_machine, Type).?,
        .bool => return "bool",
        .int => |info| {
            assert(info.signedness == .unsigned);
            return switch (info.bits) {
                8 => "int",
                16 => "int",
                32 => "int",
                64 => "int",
                128 => "int",
                else => @compileError("invalid int type"),
            };
        },
        .void => return "None",
        else => @compileError("Unhandled type: " ++ @typeName(Type)),
    }
}

fn emit_enum(
    printer: *SourceCodePrinter,
    comptime Type: type,
    comptime type_info: anytype,
    comptime python_name: []const u8,
    comptime skip_fields: []const []const u8,
) !void {
    if (@typeInfo(Type) == .@"enum") {
        try printer.print_indented("class {s}(enum.IntEnum):", .{python_name});
        printer.indent();
    } else {
        // Packed structs.
        assert(@typeInfo(Type) == .@"struct" and @typeInfo(Type).@"struct".layout == .@"packed");

        try printer.print_indented("class {s}(enum.IntFlag):", .{python_name});
        printer.indent();
        try printer.write_indented("NONE = 0");
    }

    inline for (type_info.fields, 0..) |field, i| {
        if (comptime std.mem.startsWith(u8, field.name, "deprecated_")) continue;
        comptime var skip = false;
        inline for (skip_fields) |sf| {
            skip = skip or comptime std.mem.eql(u8, sf, field.name);
        }

        if (!skip) {
            const field_name = SourceCodePrinter.to_case(field.name, .upper_case);
            if (@typeInfo(Type) == .@"enum") {
                const int_value = @intFromEnum(@field(Type, field.name));
                try printer.print_indented("{s} = {s}", .{
                    field_name,
                    if (int_value == std.math.maxInt(@TypeOf(int_value)))
                        std.fmt.comptimePrint("0x{X}", .{int_value})
                    else
                        std.fmt.comptimePrint("{}", .{int_value}),
                });
            } else {
                // Packed structs.
                try printer.print_indented("{s} = 1 << {}", .{
                    field_name,
                    i,
                });
            }
        }
    }

    printer.dedent();
    try printer.write("\n\n");
}

fn emit_struct_pack_unpack(
    printer: *SourceCodePrinter,
    comptime Type: type,
    comptime python_name: []const u8,
) !void {
    try emit_struct_format(printer, Type);
    try emit_struct_validate(printer, Type, python_name);
    try emit_struct_pack_many(printer, Type, python_name);
    try emit_struct_unpack_many(printer, Type, python_name);
}

fn emit_struct_format(printer: *SourceCodePrinter, comptime Type: type) !void {
    const type_info = @typeInfo(Type).@"struct";
    try printer.write_indent();
    try printer.write("_struct = struct.Struct(\"<");

    comptime var size: usize = 0;
    inline for (type_info.fields) |field| {
        size += @sizeOf(field.type);

        if (comptime std.mem.eql(u8, field.name, "reserved")) {
            try printer.print("{d}x", .{@sizeOf(field.type)});
        } else {
            comptime switch (@typeInfo(field.type)) {
                .int => |info| assert(info.signedness == .unsigned),
                .@"enum" => |info| assert(@typeInfo(info.tag_type).int.signedness == .unsigned),
                .@"struct" => |info| {
                    assert(info.layout == .@"packed");
                    assert(@typeInfo(info.backing_integer.?).int.signedness == .unsigned);
                },
                else => @compileError("Unhandled type: " ++ @typeName(field.type)),
            };
            try printer.print("{s}", .{switch (@bitSizeOf(field.type)) {
                8 => "B",
                16 => "H",
                32 => "I",
                64 => "Q",
                128 => "QQ", // Low then high 64 bits.
                else => @compileError("Unhandled type: " ++ @typeName(field.type)),
            }});
        }
    }
    comptime assert(size == @sizeOf(Type));
    try printer.write("\")\n");
    try printer.write_empty_line();
}

fn emit_struct_validate(
    printer: *SourceCodePrinter,
    comptime Type: type,
    comptime python_name: []const u8,
) !void {
    const type_info = @typeInfo(Type).@"struct";
    try printer.write_indented("@classmethod");
    try printer.print_indented("def _validate(cls, obj: {s}) -> None:", .{python_name});
    printer.indent();

    inline for (type_info.fields) |field| {
        if (comptime std.mem.eql(u8, field.name, "reserved")) continue;

        try printer.print_indented("validate_uint(bits={[bits]d}, name=\"{[name]s}\", " ++
            "number=obj.{[name]s})", .{
            .name = field.name,
            .bits = @bitSizeOf(field.type),
        });
    }
    printer.dedent();
    try printer.write_empty_line();
}

fn emit_struct_pack_many(
    printer: *SourceCodePrinter,
    comptime Type: type,
    comptime python_name: []const u8,
) !void {
    const type_info = @typeInfo(Type).@"struct";
    try printer.write_indented("@classmethod");
    try printer.print_indented(
        "def pack_many(cls, objs: list[{s}]) -> ctypes.Array[Any]:",
        .{python_name},
    );
    printer.indent();
    try printer.write_indented(
        "buffer = ctypes.create_string_buffer(cls._struct.size * len(objs))",
    );
    try printer.write_indented("offset = 0");
    try printer.write_indented("for obj in objs:");
    printer.indent();
    try printer.write_indented("try:");
    printer.indent();
    try printer.write_indented("cls._struct.pack_into(");
    printer.indent();
    try printer.write_indented("buffer,");
    try printer.write_indented("offset,");

    inline for (type_info.fields) |field| {
        if (comptime std.mem.eql(u8, field.name, "reserved")) continue;

        if (comptime field.type == u128) {
            try printer.print_indented("obj.{s} & 0xFFFFFFFFFFFFFFFF,", .{field.name});
            try printer.print_indented("obj.{s} >> 64,", .{field.name});
        } else {
            try printer.print_indented("obj.{s},", .{field.name});
        }
    }

    printer.dedent();
    try printer.write_indented(")");
    printer.dedent();
    try printer.write_indented("except (struct.error, TypeError) as error:");
    printer.indent();
    try printer.write_indented("cls._validate(obj)");
    try printer.write_indented("raise TypeError(str(error)) from error");
    printer.dedent();
    try printer.write_indented("offset += cls._struct.size");
    printer.dedent();
    try printer.write_indented("return buffer");
    printer.dedent();
    try printer.write_empty_line();
}

fn emit_struct_unpack_many(
    printer: *SourceCodePrinter,
    comptime Type: type,
    comptime python_name: []const u8,
) !void {
    const type_info = @typeInfo(Type).@"struct";
    try printer.write_indented("@classmethod");
    try printer.print_indented(
        "def unpack_many(cls, buffer: bytes) -> list[{s}]:",
        .{python_name},
    );
    printer.indent();
    try printer.write_indented("return [");
    printer.indent();
    try printer.print_indented("{s}(", .{python_name});
    printer.indent();

    comptime var index: usize = 0;
    inline for (type_info.fields) |field| {
        if (comptime std.mem.eql(u8, field.name, "reserved")) continue;

        if (comptime field.type == u128) {
            try printer.print_indented("{[name]s}=f[{[low]d}] | f[{[high]d}] << 64,", .{
                .name = field.name,
                .low = index,
                .high = index + 1,
            });
            index += 2;
        } else if (comptime @typeInfo(field.type) == .@"enum" or
            @typeInfo(field.type) == .@"struct")
        {
            try printer.print_indented("{[name]s}={[python_type]s}(f[{[index]d}]),", .{
                .name = field.name,
                .python_type = comptime zig_to_python(field.type),
                .index = index,
            });
            index += 1;
        } else {
            try printer.print_indented("{[name]s}=f[{[index]d}],", .{
                .name = field.name,
                .index = index,
            });
            index += 1;
        }
    }

    printer.dedent();
    try printer.write_indented(")");
    try printer.write_indented("for f in cls._struct.iter_unpack(buffer)");
    printer.dedent();
    try printer.write_indented("]");
    printer.dedent();
    try printer.write_empty_line();
}

fn emit_struct_ctypes(
    printer: *SourceCodePrinter,
    comptime Type: type,
    comptime python_name: []const u8,
    comptime generate_pack_unpack: bool,
) !void {
    const type_info = @typeInfo(Type).@"struct";
    try printer.print_indented("class C{s}(ctypes.Structure):", .{python_name});
    printer.indent();

    if (generate_pack_unpack) {
        try emit_struct_pack_unpack(printer, Type, python_name);
    } else {
        try emit_struct_from_param(printer, Type);
    }

    printer.dedent();
    try printer.print_indented("C{s}._fields_ = [ # noqa: SLF001", .{python_name});
    printer.indent();

    inline for (type_info.fields) |field| {
        try printer.print_indented("(\"{s}\", {s}),", .{
            field.name,
            zig_to_ctype(field.type),
        });
    }

    printer.dedent();
    try printer.write("]\n\n\n");
}

fn emit_struct_from_param(printer: *SourceCodePrinter, comptime Type: type) !void {
    const type_info = @typeInfo(Type).@"struct";
    try printer.write_indented("@classmethod");
    try printer.write_indented("def from_param(cls, obj: Any) -> Self:");
    printer.indent();

    inline for (type_info.fields) |field| {
        const field_type_info = @typeInfo(field.type);
        const field_is_u128 = field_type_info == .int and field_type_info.int.bits == 128;

        // Emit a bounds check for all integer types. The standard Python ctypes ones (eg,
        // ctypes.c_uint64) don't check and will happily overflow, so validate them here.
        // u128 goes through our custom c_uint128.from_param.
        if (comptime !std.mem.eql(u8, field.name, "reserved") and field_type_info == .int) {
            if (field_is_u128) {
                try printer.print_indented("{[field_name]s}_u128 = c_uint128.from_param(" ++
                    "obj.{[field_name]s}, name=\"{[field_name]s}\")", .{
                    .field_name = field.name,
                });
            } else {
                try printer.print_indented("validate_uint(bits={[int_bits]}, " ++
                    "name=\"{[field_name]s}\", number=obj.{[field_name]s})", .{
                    .field_name = field.name,
                    .int_bits = field_type_info.int.bits,
                });
            }
        }
    }

    try printer.write_indented("return cls(");
    printer.indent();

    inline for (type_info.fields) |field| {
        const field_type_info = @typeInfo(field.type);
        const field_is_u128 = field_type_info == .int and field_type_info.int.bits == 128;
        const value_prefix = if (field_is_u128) "" else "obj.";
        const value_suffix = if (field_is_u128) "_u128" else "";

        if (comptime !std.mem.eql(u8, field.name, "reserved")) {
            try printer.print_indented("{[field_name]s}={[value_prefix]s}" ++
                "{[field_name]s}{[value_suffix]s},", .{
                .field_name = field.name,
                .value_prefix = value_prefix,
                .value_suffix = value_suffix,
            });
        }
    }
    printer.dedent();
    try printer.write_indented(")");
    try printer.write_empty_line();
    printer.dedent();
}

fn emit_struct_dataclass(
    printer: *SourceCodePrinter,
    comptime type_info: anytype,
    comptime python_name: []const u8,
    has_default_initialization: bool,
) !void {
    try printer.write_indented("@dataclass");
    try printer.print_indented("class {s}:", .{python_name});
    printer.indent();

    inline for (type_info.fields) |field| {
        const field_type_info = @typeInfo(field.type);
        if (comptime !std.mem.eql(u8, field.name, "reserved")) {
            const python_type = zig_to_python(field.type);
            try printer.write_indent();
            try printer.print("{[name]s}: {[python_type]s}", .{
                .name = field.name,
                .python_type = python_type,
            });

            if (has_default_initialization) {
                try printer.write(" = ");
                if (field_type_info == .@"struct" and
                    field_type_info.@"struct".layout == .@"packed")
                {
                    // Flags:
                    try printer.print("{s}.NONE", .{python_type});
                } else {
                    if (field_type_info == .@"enum") {
                        // Enums - initialized with the default value.
                        try printer.print("{s}.{s}", .{
                            python_type,
                            SourceCodePrinter.to_case(
                                @tagName(@as(field.type, @enumFromInt(0))),
                                .upper_case,
                            ),
                        });
                    } else {
                        // Simple integer types:
                        try printer.write("0");
                    }
                }
            }
            try printer.write("\n");
        }
    }

    printer.dedent();
    try printer.write("\n\n");
}

fn ctype_type_name(comptime Type: type) []const u8 {
    if (Type == u128) {
        return "c_uint128";
    }

    return comptime "C" ++ mapping_name_from_type(mappings_all, Type).?;
}

fn emit_method(
    printer: *SourceCodePrinter,
    comptime operation: tb.Operation,
    options: struct { is_async: bool },
) !void {
    const event_type = comptime if (operation.is_batchable())
        "list[" ++ zig_to_python(operation.EventType()) ++ "]"
    else
        zig_to_python(operation.EventType());

    const result_type =
        comptime "list[" ++ zig_to_python(operation.ResultType()) ++ "]";

    // For ergonomics, the client allows calling things like .query_accounts(filter) even
    // though the _submit function requires a list for everything. Wrap them here.
    const event_name_or_list = comptime if (!operation.is_batchable())
        "[" ++ event_name(operation) ++ "]"
    else
        event_name(operation);

    // NB: _submit is loosely annotated, the operations define interfaces for the Python developer.
    try printer.print(
        \\    {[prefix_fn]s}def {[fn_name]s}(self, {[event_name]s}: {[event_type]s}) -> {[result_type]s}:
        \\        return {[prefix_call]s}self._submit(  # type: ignore[no-any-return]
        \\            Operation.{[uppercase_name]s},
        \\            {[event_name_or_list]s},
        \\            {[event_type_c]s},
        \\            {[result_type_c]s},
        \\        )
        \\
        \\
    ,
        .{
            .prefix_fn = if (options.is_async) "async " else "",
            .fn_name = @tagName(operation),
            .event_name = event_name(operation),
            .event_type = event_type,
            .result_type = result_type,
            .event_name_or_list = event_name_or_list,
            .prefix_call = if (options.is_async) "await " else "",
            .uppercase_name = SourceCodePrinter.to_case(@tagName(operation), .upper_case),
            .event_type_c = ctype_type_name(operation.EventType()),
            .result_type_c = ctype_type_name(operation.ResultType()),
        },
    );
}

pub fn main(init: std.process.Init) !void {
    @setEvalBranchQuota(100_000);

    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var buffer: std.Io.Writer.Allocating = .init(allocator);
    var printer = SourceCodePrinter.init(allocator, &buffer.writer, .{
        .indent_width = 4,
        .indent_char = ' ',
        .comment_marker = "#",
    });
    try printer.write(
        \\#########################################################
        \\## This file was auto-generated by python_bindings.zig ##
        \\##              Do not manually modify.                ##
        \\#########################################################
        \\from __future__ import annotations
        \\
        \\import ctypes
        \\import enum
        \\import struct
        \\import sys
        \\from dataclasses import dataclass
        \\from collections.abc import Callable # noqa: TCH003
        \\from typing import Any
        \\if sys.version_info >= (3, 11):
        \\    from typing import Self
        \\else:
        \\    from typing_extensions import Self
        \\
        \\from .lib import c_uint128, tbclient, validate_uint
        \\
        \\# Use slots=True if the version of Python is new enough (3.10+) to support it.
        \\if sys.version_info >= (3, 10):
        \\    # mypy: ignore assignment (3.10+) and unused-ignore (pre 3.10)
        \\    dataclass = dataclass(slots=True) # type: ignore[assignment, unused-ignore]
        \\
        \\
        \\
    );

    // Emit enum and direct declarations.
    inline for (mappings_all) |type_mapping| {
        const ZigType, const python_name = type_mapping;

        switch (@typeInfo(ZigType)) {
            .@"struct" => |info| switch (info.layout) {
                .auto => @compileError("Invalid C struct type: " ++ @typeName(ZigType)),
                .@"packed" => try emit_enum(&printer, ZigType, info, python_name, &.{"padding"}),
                .@"extern" => continue,
            },
            .@"enum" => |info| {
                comptime var skip: []const []const u8 = &.{};
                if (ZigType == exports.tb_operation) {
                    skip = &.{ "reserved", "root", "register" };
                }

                try emit_enum(&printer, ZigType, info, python_name, skip);
            },
            else => {
                try printer.print_indented("{s} = {s}", .{
                    python_name,
                    zig_to_ctype(ZigType),
                });
                try printer.write_empty_line();
            },
        }
    }

    // Emit dataclass declarations
    inline for (mappings_state_machine) |type_mapping| {
        const ZigType, const python_name = type_mapping;
        const has_default_initialization = switch (ZigType) {
            tb.AccountFilter,
            tb.QueryFilter,
            tb.CreateAccountResult,
            tb.CreateTransferResult,
            tb.AccountBalance,
            => false,
            else => true,
        };

        // Enums, non-extern structs and everything else have been emitted by the first pass.
        switch (@typeInfo(ZigType)) {
            .@"struct" => |info| switch (info.layout) {
                .@"extern" => try emit_struct_dataclass(
                    &printer,
                    info,
                    python_name,
                    has_default_initialization,
                ),
                else => {},
            },
            else => {},
        }
    }

    // Emit ctype struct and enum type declarations.
    inline for (mappings_all) |type_mapping| {
        const ZigType, const python_name = type_mapping;

        const generate_pack_unpack = comptime mapping_name_from_type(
            mappings_state_machine,
            ZigType,
        ) != null;

        switch (@typeInfo(ZigType)) {
            .@"struct" => |info| switch (info.layout) {
                .auto => @compileError("Invalid C struct type: " ++ @typeName(ZigType)),
                .@"packed" => continue,
                .@"extern" => try emit_struct_ctypes(
                    &printer,
                    ZigType,
                    python_name,
                    generate_pack_unpack,
                ),
            },
            else => continue,
        }
    }

    // Emit function declarations corresponding to the underlying libtbclient exported functions.
    // TODO: use `std.meta.declaractions` and generate with pub + export functions.
    try printer.write(
        \\# Don't be tempted to use c_char_p for bytes_ptr - it's for null terminated strings only.
        \\OnCompletion = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.POINTER(CBatch),
        \\                                ctypes.c_uint64, ctypes.c_void_p, ctypes.c_uint32)
        \\LogHandler = ctypes.CFUNCTYPE(None, ctypes.c_uint, ctypes.c_void_p, ctypes.c_uint)
        \\
        \\class InitParameters(ctypes.Structure):
        \\    _fields_ = [("cluster_id", c_uint128), ("client_id", c_uint128),
        \\                ("addresses_ptr", ctypes.c_void_p), ("addresses_len", ctypes.c_uint64)]
        \\
        \\# Initialize a new TigerBeetle client which connects to the addresses provided and
        \\# completes submitted batches by invoking the callback with the given context.
        \\tb_client_init = tbclient.tb_client_init
        \\tb_client_init.restype = InitStatus
        \\tb_client_init.argtypes = [ctypes.POINTER(CClient), ctypes.POINTER(ctypes.c_uint8 * 16),
        \\                           ctypes.c_char_p, ctypes.c_uint32, ctypes.c_void_p,
        \\                           OnCompletion]
        \\
        \\# Returns the cluster_id and addresses passed in to either tb_client_init.
        \\tb_client_init_parameters = tbclient.tb_client_init_parameters
        \\tb_client_init_parameters.restype = ClientStatus
        \\tb_client_init_parameters.argtypes = [ctypes.POINTER(CClient),
        \\                                      ctypes.POINTER(InitParameters)]
        \\
        \\# Closes the client, causing any previously submitted batches to be completed with
        \\# `TB_BATCH_CLIENT_CLOSED` before freeing any allocated client resources from init.
        \\# It is undefined behavior to use any functions on the client once deinit is called.
        \\tb_client_deinit = tbclient.tb_client_deinit
        \\tb_client_deinit.restype = ClientStatus
        \\tb_client_deinit.argtypes = [ctypes.POINTER(CClient)]
        \\
        \\# Submit a batch with its operation, data, and data_size fields set.
        \\# Once completed, `on_completion` will be invoked with `on_completion_ctx` and the given
        \\# batch on the `tb_client` thread (separate from caller's thread).
        \\tb_client_submit = tbclient.tb_client_submit
        \\tb_client_submit.restype = ClientStatus
        \\tb_client_submit.argtypes = [ctypes.POINTER(CClient), ctypes.POINTER(CBatch)]
        \\
        \\tb_client_register_log_callback = tbclient.tb_client_register_log_callback
        \\tb_client_register_log_callback.restype = RegisterLogCallbackStatus
        \\# Need to pass in None to clear - ctypes will error if argtypes is set.
        \\# tb_client_register_log_callback.argtypes = [LogHandler, ctypes.c_bool]
        \\
        \\
        \\
    );

    inline for (.{ true, false }) |is_async| {
        const prefix_class = if (is_async) "Async" else "";

        // This is annotated loosely, the operations calling it will contain their
        // own annotations so the interface is clear to Python as well.
        try printer.print(
            \\class {s}StateMachineMixin:
            \\    _submit: Callable[[Operation, Any, Any, Any], Any]
            \\
        , .{prefix_class});

        const operations: []const tb.Operation = &.{
            .create_accounts,
            .create_transfers,
            .lookup_accounts,
            .lookup_transfers,
            .get_account_transfers,
            .get_account_balances,
            .query_accounts,
            .query_transfers,
        };
        inline for (operations) |operation| {
            try emit_method(&printer, operation, .{ .is_async = is_async });
        }

        try printer.write("\n\n");
    }

    try std.Io.File.stdout().writeStreamingAll(init.io, buffer.written());
}

/// Used by client code generation to make clearer APIs: the name of the Event parameter,
/// when used as a variable.
/// Inline function so that `operation` can be known at comptime.
fn event_name(comptime operation: tb.Operation) []const u8 {
    return switch (operation) {
        .create_accounts => "accounts",
        .create_transfers => "transfers",
        .lookup_accounts => "accounts",
        .lookup_transfers => "transfers",
        .get_account_transfers => "filter",
        .get_account_balances => "filter",
        .query_accounts => "query_filter",
        .query_transfers => "query_filter",
        else => comptime unreachable,
    };
}
