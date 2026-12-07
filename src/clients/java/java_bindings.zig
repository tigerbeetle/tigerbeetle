const std = @import("std");

const vsr = @import("vsr");
const stdx = vsr.stdx;
const SourceCodePrinter = stdx.SourceCodePrinter;
const tb = vsr.tigerbeetle;
const tb_client = vsr.tb_client;
const exports = tb_client.exports;
const assert = std.debug.assert;

const TypeMapping = struct {
    name: []const u8,
    private_fields: []const []const u8 = &.{},
    readonly_fields: []const []const u8 = &.{},
    docs_link: ?[]const u8 = null,
    visibility: enum { public, internal } = .public,
    constants: []const u8 = "",

    pub fn is_private(comptime self: @This(), name: []const u8) bool {
        inline for (self.private_fields) |field| {
            if (std.mem.eql(u8, field, name)) {
                return true;
            }
        } else return false;
    }

    pub fn is_read_only(comptime self: @This(), name: []const u8) bool {
        inline for (self.readonly_fields) |field| {
            if (std.mem.eql(u8, field, name)) {
                return true;
            }
        } else return false;
    }
};

/// Some 128-bit fields are better represented as `java.math.BigInteger`,
/// otherwise they are considered IDs and exposed as an array of bytes.
const big_integer = struct {
    const fields = .{
        "credits_posted",
        "credits_pending",
        "debits_posted",
        "debits_pending",
        "amount",
    };

    fn contains(comptime field: []const u8) bool {
        return comptime blk: for (fields) |value| {
            if (std.mem.eql(u8, field, value)) break :blk true;
        } else false;
    }

    fn contains_any(comptime type_info: anytype) bool {
        return comptime blk: for (type_info.fields) |field| {
            if (contains(field.name)) break :blk true;
        } else false;
    }
};

const type_mappings = .{
    .{ tb.AccountFlags, TypeMapping{
        .name = "AccountFlags",
        .private_fields = &.{"padding"},
        .docs_link = "reference/account#flags",
    } },
    .{ tb.TransferFlags, TypeMapping{
        .name = "TransferFlags",
        .private_fields = &.{"padding"},
        .docs_link = "reference/transfer#flags",
    } },
    .{ tb.AccountFilterFlags, TypeMapping{
        .name = "AccountFilterFlags",
        .private_fields = &.{"padding"},
        .visibility = .internal,
    } },
    .{ tb.QueryFilterFlags, TypeMapping{
        .name = "QueryFilterFlags",
        .private_fields = &.{"padding"},
        .visibility = .internal,
    } },
    .{ tb.Account, TypeMapping{
        .name = "AccountBatch",
        .private_fields = &.{"reserved"},
        .readonly_fields = &.{
            "debits_pending",
            "credits_pending",
            "debits_posted",
            "credits_posted",
        },
        .docs_link = "reference/account#",
    } },
    .{ tb.AccountBalance, TypeMapping{
        .name = "AccountBalanceBatch",
        .private_fields = &.{"reserved"},
        .readonly_fields = &.{
            "debits_pending",
            "credits_pending",
            "debits_posted",
            "credits_posted",
            "timestamp",
        },
        .docs_link = "reference/account-balances#",
    } },
    .{
        tb.Transfer,
        TypeMapping{
            .name = "TransferBatch",
            .private_fields = &.{"reserved"},
            .readonly_fields = &.{},
            .docs_link = "reference/transfer#",
            .constants =
            \\    public static final BigInteger AMOUNT_MAX = UInt128.INT_MAX;
            \\
            ,
        },
    },
    .{ tb.CreateAccountStatus, TypeMapping{
        .name = "CreateAccountStatus",
        .docs_link = "reference/requests/create_accounts#",
    } },
    .{ tb.CreateTransferStatus, TypeMapping{
        .name = "CreateTransferStatus",
        .docs_link = "reference/requests/create_transfers#",
    } },
    .{ tb.CreateAccountResult, TypeMapping{
        .name = "CreateAccountResultBatch",
        .private_fields = &.{"reserved"},
        .readonly_fields = &.{ "timestamp", "status" },
    } },
    .{ tb.CreateTransferResult, TypeMapping{
        .name = "CreateTransferResultBatch",
        .private_fields = &.{"reserved"},
        .readonly_fields = &.{ "timestamp", "status" },
    } },
    .{ tb.AccountFilter, TypeMapping{
        .name = "AccountFilterBatch",
        .visibility = .internal,
        .private_fields = &.{"reserved"},
    } },
    .{ tb.QueryFilter, TypeMapping{
        .name = "QueryFilterBatch",
        .visibility = .internal,
        .private_fields = &.{"reserved"},
    } },
    .{ exports.tb_operation, TypeMapping{
        .name = "TBOperation",
        .visibility = .internal,
        .private_fields = &.{"pulse"},
    } },
    .{ exports.tb_init_status, TypeMapping{
        .name = "InitializationStatus",
    } },
    .{ exports.tb_client_status, TypeMapping{
        .name = "ClientStatus",
        .visibility = .internal,
    } },
    .{ exports.tb_batch_status, TypeMapping{
        .name = "BatchStatus",
        .visibility = .internal,
    } },
};

const auto_generated_code_notice =
    \\//////////////////////////////////////////////////////////
    \\// This file was auto-generated by java_bindings.zig
    \\// Do not manually modify.
    \\//////////////////////////////////////////////////////////
    \\
;

fn java_type(
    comptime Type: type,
) []const u8 {
    switch (@typeInfo(Type)) {
        .@"enum" => return comptime get_mapped_type_name(Type) orelse @compileError(
            "Type " ++ @typeName(Type) ++ " not mapped.",
        ),
        .@"struct" => |info| switch (info.layout) {
            .@"packed" => return comptime java_type(std.meta.Int(.unsigned, @bitSizeOf(Type))),
            else => return comptime get_mapped_type_name(Type) orelse @compileError(
                "Type " ++ @typeName(Type) ++ " not mapped.",
            ),
        },
        .int => |info| {
            // For better API ergonomy,
            // we expose 16-bit unsigned integers in Java as "int" instead of "short".
            // Even though, the backing fields are always stored as "short".
            assert(info.signedness == .unsigned);
            return switch (info.bits) {
                1 => "byte",
                8 => "byte",
                16, 32 => "int",
                64 => "long",
                else => @compileError("invalid int type"),
            };
        },
        else => @compileError("Unhandled type: " ++ @typeName(Type)),
    }
}

fn get_mapped_type_name(comptime Type: type) ?[]const u8 {
    inline for (type_mappings) |type_mapping| {
        if (Type == type_mapping[0]) {
            return type_mapping[1].name;
        }
    } else return null;
}

fn emit_enum(
    printer: *SourceCodePrinter,
    comptime Type: type,
    comptime mapping: TypeMapping,
    comptime int_type: []const u8,
) !void {
    try printer.print(
        \\{[notice]s}
        \\package com.tigerbeetle;
        \\
        \\{[visibility]s}enum {[name]s} {{
        \\
    , .{
        .visibility = if (mapping.visibility == .internal) "" else "public ",
        .notice = auto_generated_code_notice,
        .name = mapping.name,
    });

    const fields = comptime fields: {
        const EnumField = std.builtin.Type.EnumField;
        const type_info = @typeInfo(Type).@"enum";
        var fields: []const EnumField = &[_]EnumField{};
        for (type_info.fields) |field| {
            if (mapping.is_private(field.name)) continue;
            if (std.mem.startsWith(u8, field.name, "deprecated_")) continue;
            fields = fields ++ [_]EnumField{field};
        }
        break :fields fields;
    };

    printer.indent();
    inline for (fields, 0..) |field, i| {
        if (mapping.docs_link) |docs_link| {
            try printer.print(
                \\
                \\    /**
                \\     * @see <a href="https://docs.tigerbeetle.com/{[docs_link]s}{[field_name]s}">{[field_name]s}</a>
                \\     */
                \\
            , .{
                .docs_link = docs_link,
                .field_name = field.name,
            });
        }

        const int_value = @intFromEnum(@field(Type, field.name));
        try printer.print_indented("{[enum_name]s}(({[int_type]s}) {[value]s}){[separator]c}", .{
            .enum_name = SourceCodePrinter.to_case(field.name, .pascal_case),
            .int_type = int_type,
            .value = if (int_value == std.math.maxInt(@TypeOf(int_value)))
                std.fmt.comptimePrint("0x{X}", .{int_value})
            else
                std.fmt.comptimePrint("{}", .{int_value}),
            .separator = if (i == fields.len - 1) ';' else ',',
        });
    }
    printer.dedent();

    try printer.print(
        \\
        \\    public final {[int_type]s} value;
        \\
        \\    {[name]s}({[int_type]s} value) {{
        \\        this.value = value;
        \\    }}
        \\
        \\    public static {[name]s} fromValue({[int_type]s} value) {{
        \\        switch (value) {{
        \\
    , .{
        .int_type = int_type,
        .name = mapping.name,
    });

    // `case` labels are inside the enum, `fromValue` and `switch`.
    for (0..3) |_| printer.indent();
    inline for (fields) |field| {
        const int_value = @intFromEnum(@field(Type, field.name));
        try printer.print_indented("case {[int_cast]s}{[value]s}: return {[enum_name]s};", .{
            .enum_name = SourceCodePrinter.to_case(field.name, .pascal_case),
            // Explicitly cast numeric literals to types other than `int`.
            .int_cast = if (std.mem.eql(u8, int_type, "int")) "" else "(" ++ int_type ++ ")",
            .value = if (int_value == std.math.maxInt(@TypeOf(int_value)))
                std.fmt.comptimePrint("0x{X}", .{int_value})
            else
                std.fmt.comptimePrint("{}", .{int_value}),
        });
    }
    for (0..3) |_| printer.dedent();

    try printer.print(
        \\            default: throw new IllegalArgumentException(
        \\                String.format("Invalid {[name]s} value=%d", value));
        \\        }}
        \\    }}
        \\}}
        \\
        \\
    , .{
        .name = mapping.name,
    });
}

fn emit_packed_enum(
    printer: *SourceCodePrinter,
    comptime type_info: anytype,
    comptime mapping: TypeMapping,
    comptime int_type: []const u8,
) !void {
    try printer.print(
        \\{[notice]s}
        \\package com.tigerbeetle;
        \\
        \\{[visibility]s}interface {[name]s} {{
        \\    {[int_type]s} NONE = ({[int_type]s}) 0;
        \\
    , .{
        .visibility = if (mapping.visibility == .internal) "" else "public ",
        .notice = auto_generated_code_notice,
        .name = mapping.name,
        .int_type = int_type,
    });

    printer.indent();
    inline for (type_info.fields, 0..) |field, i| {
        if (comptime mapping.is_private(field.name)) continue;

        if (mapping.docs_link) |docs_link| {
            try printer.print(
                \\
                \\    /**
                \\     * @see <a href="https://docs.tigerbeetle.com/{[docs_link]s}{[field_name]s}">{[field_name]s}</a>
                \\     */
                \\
            , .{
                .docs_link = docs_link,
                .field_name = field.name,
            });
        }

        try printer.print_indented("{[int_type]s} {[enum_name]s} = " ++
            "({[int_type]s}) (1 << {[value]d});", .{
            .int_type = int_type,
            .enum_name = SourceCodePrinter.to_case(field.name, .upper_case),
            .value = i,
        });
    }
    printer.dedent();

    try printer.write_empty_line();

    inline for (type_info.fields) |field| {
        if (comptime mapping.is_private(field.name)) continue;

        try printer.print(
            \\    static boolean has{[flag_name]s}(final {[int_type]s} flags) {{
            \\        return (flags & {[enum_name]s}) == {[enum_name]s};
            \\    }}
            \\
            \\
        , .{
            .flag_name = SourceCodePrinter.to_case(field.name, .pascal_case),
            .int_type = int_type,
            .enum_name = SourceCodePrinter.to_case(field.name, .upper_case),
        });
    }

    try printer.write(
        \\}
        \\
    );
}

fn batch_type(comptime Type: type) []const u8 {
    switch (@typeInfo(Type)) {
        .int => |info| {
            assert(info.signedness == .unsigned);
            switch (info.bits) {
                16 => return "UInt16",
                32 => return "UInt32",
                64 => return "UInt64",
                else => {},
            }
        },
        .@"struct" => |info| switch (info.layout) {
            .@"packed" => return batch_type(std.meta.Int(.unsigned, @bitSizeOf(Type))),
            else => {},
        },
        .@"enum" => return batch_type(std.meta.Int(.unsigned, @bitSizeOf(Type))),
        else => {},
    }

    @compileError("Unhandled type: " ++ @typeName(Type));
}

fn emit_batch(
    printer: *SourceCodePrinter,
    comptime type_info: anytype,
    comptime mapping: TypeMapping,
    comptime size: usize,
) !void {
    try printer.print(
        \\{[notice]s}
        \\package com.tigerbeetle;
        \\
        \\import java.nio.ByteBuffer;
        \\{[big_integer_import]s}
        \\
        \\{[visibility]s}final class {[name]s} extends Batch {{
        \\
        \\{[constants]s}
        \\    interface Struct {{
        \\        int SIZE = {[size]d};
        \\
        \\
    , .{
        .visibility = if (mapping.visibility == .internal) "" else "public ",
        .notice = auto_generated_code_notice,
        .name = mapping.name,
        .size = size,
        .big_integer_import = if (big_integer.contains_any(type_info))
            "import java.math.BigInteger;"
        else
            "",
        .constants = mapping.constants,
    });

    // Fields offset:
    var offset: usize = 0;
    for (0..2) |_| printer.indent();
    inline for (type_info.fields) |field| {
        try printer.print_indented("int {[field_name]s} = {[offset]d};", .{
            .field_name = SourceCodePrinter.to_case(field.name, .pascal_case),
            .offset = offset,
        });

        offset += @sizeOf(field.type);
    }
    for (0..2) |_| printer.dedent();

    // Constructors:
    try printer.print(
        \\    }}
        \\
        \\    /**
        \\     * Creates an empty batch with the desired maximum capacity.
        \\     * <p>
        \\     * Once created, an instance cannot be resized, however it may contain any number of elements
        \\     * between zero and its {{@link #getCapacity capacity}}.
        \\     *
        \\     * @param capacity the maximum capacity.
        \\     * @throws IllegalArgumentException if capacity is negative.
        \\     */
        \\    public {[name]s}(final int capacity) {{
        \\        super(capacity, Struct.SIZE);
        \\    }}
        \\
        \\    {[name]s}(final ByteBuffer buffer) {{
        \\        super(buffer, Struct.SIZE);
        \\    }}
        \\
        \\
    , .{
        .name = mapping.name,
    });

    // Properties:
    inline for (type_info.fields) |field| {
        if (field.type == u128) {
            try emit_u128_batch_accessors(printer, mapping, field);
        } else {
            try emit_batch_accessors(printer, mapping, field);
        }
    }

    try printer.write(
        \\}
        \\
        \\
    );
}

fn emit_batch_accessors(
    printer: *SourceCodePrinter,
    comptime mapping: TypeMapping,
    comptime field: anytype,
) !void {
    comptime assert(field.type != u128);
    const is_private = comptime mapping.is_private(field.name);
    const is_read_only = comptime mapping.is_read_only(field.name);

    // Get:
    try printer.write(
        \\    /**
        \\     * @throws IllegalStateException if not at a {@link #isValidPosition valid position}.
        \\
    );

    if (mapping.docs_link) |docs_link| {
        try printer.print(
            \\     * @see <a href="https://docs.tigerbeetle.com/{[docs_link]s}{[field_name]s}">{[field_name]s}</a>
            \\     */
            \\
        , .{
            .docs_link = docs_link,
            .field_name = field.name,
        });
    } else {
        try printer.write(
            \\     */
            \\
        );
    }

    if (@typeInfo(field.type) == .array) {
        try printer.print(
            \\    {[visibility]s}byte[] get{[property]s}() {{
            \\        return getArray(at(Struct.{[property]s}), {[array_len]d});
            \\    }}
            \\
            \\
        , .{
            .visibility = if (is_private) "" else "public ",
            .property = SourceCodePrinter.to_case(field.name, .pascal_case),
            .array_len = @typeInfo(field.type).array.len,
        });
    } else {
        try printer.print(
            \\    {[visibility]s}{[java_type]s} get{[property]s}() {{
            \\        final var value = get{[batch_type]s}(at(Struct.{[property]s}));
            \\        return {[return_expression]s};
            \\    }}
            \\
            \\
        , .{
            .visibility = if (is_private) "" else "public ",
            .java_type = java_type(field.type),
            .property = SourceCodePrinter.to_case(field.name, .pascal_case),
            .batch_type = batch_type(field.type),
            .return_expression = comptime if (@typeInfo(field.type) == .@"enum")
                get_mapped_type_name(field.type).? ++ ".fromValue(value)"
            else
                "value",
        });
    }

    // Set:
    try printer.print(
        \\    /**
        \\     * @param {[param_name]s}
        \\     * @throws IllegalStateException if not at a {{@link #isValidPosition valid position}}.
        \\     * @throws IllegalStateException if a {{@link #isReadOnly() read-only}} batch.
        \\
    , .{
        .param_name = SourceCodePrinter.to_case(field.name, .camel_case),
    });

    if (mapping.docs_link) |docs_link| {
        try printer.print(
            \\     * @see <a href="https://docs.tigerbeetle.com/{[docs_link]s}{[field_name]s}">{[field_name]s}</a>
            \\     */
            \\
        , .{
            .docs_link = docs_link,
            .field_name = field.name,
        });
    } else {
        try printer.write(
            \\     */
            \\
        );
    }

    if (@typeInfo(field.type) == .array) {
        try printer.print(
            \\    {[visibility]s}void set{[property]s}(byte[] {[param_name]s}) {{
            \\        if ({[param_name]s} == null)
            \\            {[param_name]s} = new byte[{[array_len]d}];
            \\        if ({[param_name]s}.length != {[array_len]d})
            \\            throw new IllegalArgumentException("Reserved must be {[array_len]d} bytes long");
            \\        putArray(at(Struct.{[property]s}), {[param_name]s});
            \\    }}
            \\
            \\
        , .{
            .property = SourceCodePrinter.to_case(field.name, .pascal_case),
            .param_name = SourceCodePrinter.to_case(field.name, .camel_case),
            .visibility = if (is_private or is_read_only) "" else "public ",
            .array_len = @typeInfo(field.type).array.len,
        });
    } else {
        try printer.print(
            \\    {[visibility]s}void set{[property]s}(final {[java_type]s} {[param_name]s}) {{
            \\        put{[batch_type]s}(at(Struct.{[property]s}), {[param_name]s}{[value_expression]s});
            \\    }}
            \\
            \\
        , .{
            .property = SourceCodePrinter.to_case(field.name, .pascal_case),
            .param_name = SourceCodePrinter.to_case(field.name, .camel_case),
            .visibility = if (is_private or is_read_only) "" else "public ",
            .batch_type = batch_type(field.type),
            .java_type = java_type(field.type),
            .value_expression = if (comptime @typeInfo(field.type) == .@"enum")
                ".value"
            else
                "",
        });
    }
}

// We offer multiple APIs for dealing with UInt128 in Java:
// - A byte array, heap-allocated, for ids and user_data;
// - A BigInteger, heap-allocated, for balances and amounts;
// - Two 64-bit integers (long), stack-allocated, for both cases;
fn emit_u128_batch_accessors(
    printer: *SourceCodePrinter,
    comptime mapping: TypeMapping,
    comptime field: anytype,
) !void {
    comptime assert(field.type == u128);
    const is_private = comptime mapping.is_private(field.name);
    const is_read_only = comptime mapping.is_read_only(field.name);

    if (big_integer.contains(field.name)) {
        // Get BigInteger:
        try printer.write(
            \\    /**
            \\     * @return a {@link java.math.BigInteger} representing the 128-bit value.
            \\     * @throws IllegalStateException if not at a {@link #isValidPosition valid position}.
            \\
        );

        if (mapping.docs_link) |docs_link| {
            try printer.print(
                \\     * @see <a href="https://docs.tigerbeetle.com/{[docs_link]s}{[field_name]s}">{[field_name]s}</a>
                \\     */
                \\
            , .{
                .docs_link = docs_link,
                .field_name = field.name,
            });
        } else {
            try printer.write(
                \\     */
                \\
            );
        }

        try printer.print(
            \\    {[visibility]s}BigInteger get{[property]s}() {{
            \\        final var index = at(Struct.{[property]s});
            \\        return UInt128.asBigInteger(
            \\            getUInt128(index, UInt128.LeastSignificant),
            \\            getUInt128(index, UInt128.MostSignificant));
            \\    }}
            \\
            \\
        , .{
            .visibility = if (is_private) "" else "public ",
            .property = SourceCodePrinter.to_case(field.name, .pascal_case),
        });
    } else {
        // Get array:
        try printer.write(
            \\    /**
            \\     * @return an array of 16 bytes representing the 128-bit value.
            \\     * @throws IllegalStateException if not at a {@link #isValidPosition valid position}.
            \\
        );

        if (mapping.docs_link) |docs_link| {
            try printer.print(
                \\     * @see <a href="https://docs.tigerbeetle.com/{[docs_link]s}{[field_name]s}">{[field_name]s}</a>
                \\     */
                \\
            , .{
                .docs_link = docs_link,
                .field_name = field.name,
            });
        } else {
            try printer.write(
                \\     */
                \\
            );
        }

        try printer.print(
            \\    {[visibility]s}byte[] get{[property]s}() {{
            \\        return getUInt128(at(Struct.{[property]s}));
            \\    }}
            \\
            \\
        , .{
            .visibility = if (is_private) "" else "public ",
            .property = SourceCodePrinter.to_case(field.name, .pascal_case),
        });
    }

    // Get long:
    try printer.write(
        \\    /**
        \\     * @param part a {@link UInt128} enum indicating which part of the 128-bit value
        \\              is to be retrieved.
        \\     * @return a {@code long} representing the first 8 bytes of the 128-bit value if
        \\     *         {@link UInt128#LeastSignificant} is informed, or the last 8 bytes if
        \\     *         {@link UInt128#MostSignificant}.
        \\     * @throws IllegalStateException if not at a {@link #isValidPosition valid position}.
        \\
    );

    if (mapping.docs_link) |docs_link| {
        try printer.print(
            \\     * @see <a href="https://docs.tigerbeetle.com/{[docs_link]s}{[field_name]s}">{[field_name]s}</a>
            \\     */
            \\
        , .{
            .docs_link = docs_link,
            .field_name = field.name,
        });
    } else {
        try printer.write(
            \\     */
            \\
        );
    }

    try printer.print(
        \\    {[visibility]s}long get{[property]s}(final UInt128 part) {{
        \\        return getUInt128(at(Struct.{[property]s}), part);
        \\    }}
        \\
        \\
    , .{
        .visibility = if (is_private) "" else "public ",
        .property = SourceCodePrinter.to_case(field.name, .pascal_case),
    });

    if (big_integer.contains(field.name)) {
        // Set BigInteger:
        try printer.print(
            \\    /**
            \\     * @param {[param_name]s} a {{@link java.math.BigInteger}} representing the 128-bit value.
            \\     * @throws IllegalStateException if not at a {{@link #isValidPosition valid position}}.
            \\     * @throws IllegalStateException if a {{@link #isReadOnly() read-only}} batch.
            \\
        , .{
            .param_name = SourceCodePrinter.to_case(field.name, .camel_case),
        });

        if (mapping.docs_link) |docs_link| {
            try printer.print(
                \\     * @see <a href="https://docs.tigerbeetle.com/{[docs_link]s}{[field_name]s}">{[field_name]s}</a>
                \\     */
                \\
            , .{
                .docs_link = docs_link,
                .field_name = field.name,
            });
        } else {
            try printer.write(
                \\     */
                \\
            );
        }

        try printer.print(
            \\    {[visibility]s}void set{[property]s}(final BigInteger {[param_name]s}) {{
            \\        putUInt128(at(Struct.{[property]s}), UInt128.asBytes({[param_name]s}));
            \\    }}
            \\
            \\
        , .{
            .visibility = if (is_private or is_read_only) "" else "public ",
            .property = SourceCodePrinter.to_case(field.name, .pascal_case),
            .param_name = SourceCodePrinter.to_case(field.name, .camel_case),
        });
    } else {
        // Set array:
        try printer.print(
            \\    /**
            \\     * @param {[param_name]s} an array of 16 bytes representing the 128-bit value.
            \\     * @throws IllegalArgumentException if {{@code {[param_name]s}}} is not 16 bytes long.
            \\     * @throws IllegalStateException if not at a {{@link #isValidPosition valid position}}.
            \\     * @throws IllegalStateException if a {{@link #isReadOnly() read-only}} batch.
            \\
        , .{
            .param_name = SourceCodePrinter.to_case(field.name, .camel_case),
        });

        if (mapping.docs_link) |docs_link| {
            try printer.print(
                \\     * @see <a href="https://docs.tigerbeetle.com/{[docs_link]s}{[field_name]s}">{[field_name]s}</a>
                \\     */
                \\
            , .{
                .docs_link = docs_link,
                .field_name = field.name,
            });
        } else {
            try printer.write(
                \\     */
                \\
            );
        }

        try printer.print(
            \\    {[visibility]s}void set{[property]s}(final byte[] {[param_name]s}) {{
            \\        putUInt128(at(Struct.{[property]s}), {[param_name]s});
            \\    }}
            \\
            \\
        , .{
            .visibility = if (is_private or is_read_only) "" else "public ",
            .property = SourceCodePrinter.to_case(field.name, .pascal_case),
            .param_name = SourceCodePrinter.to_case(field.name, .camel_case),
        });
    }

    // Set long:
    try printer.write(
        \\    /**
        \\     * @param leastSignificant a {@code long} representing the first 8 bytes of the 128-bit value.
        \\     * @param mostSignificant a {@code long} representing the last 8 bytes of the 128-bit value.
        \\     * @throws IllegalStateException if not at a {@link #isValidPosition valid position}.
        \\     * @throws IllegalStateException if a {@link #isReadOnly() read-only} batch.
        \\
    );

    if (mapping.docs_link) |docs_link| {
        try printer.print(
            \\     * @see <a href="https://docs.tigerbeetle.com/{[docs_link]s}{[field_name]s}">{[field_name]s}</a>
            \\     */
            \\
        , .{
            .docs_link = docs_link,
            .field_name = field.name,
        });
    } else {
        try printer.write(
            \\     */
            \\
        );
    }

    try printer.print(
        \\    {[visibility]s}void set{[property]s}(final long leastSignificant, final long mostSignificant) {{
        \\        putUInt128(at(Struct.{[property]s}), leastSignificant, mostSignificant);
        \\    }}
        \\
        \\
    , .{
        .visibility = if (is_private or is_read_only) "" else "public ",
        .property = SourceCodePrinter.to_case(field.name, .pascal_case),
    });

    // Set long without most significant bits
    try printer.write(
        \\    /**
        \\     * @param leastSignificant a {@code long} representing the first 8 bytes of the 128-bit value.
        \\     * @throws IllegalStateException if not at a {@link #isValidPosition valid position}.
        \\     * @throws IllegalStateException if a {@link #isReadOnly() read-only} batch.
        \\
    );

    if (mapping.docs_link) |docs_link| {
        try printer.print(
            \\     * @see <a href="https://docs.tigerbeetle.com/{[docs_link]s}{[field_name]s}">{[field_name]s}</a>
            \\     */
            \\
        , .{
            .docs_link = docs_link,
            .field_name = field.name,
        });
    } else {
        try printer.write(
            \\     */
            \\
        );
    }

    try printer.print(
        \\    {[visibility]s}void set{[property]s}(final long leastSignificant) {{
        \\        putUInt128(at(Struct.{[property]s}), leastSignificant, 0);
        \\    }}
        \\
        \\
    , .{
        .visibility = if (is_private or is_read_only) "" else "public ",
        .property = SourceCodePrinter.to_case(field.name, .pascal_case),
    });
}

pub fn generate_bindings(
    comptime ZigType: type,
    comptime mapping: TypeMapping,
    printer: *SourceCodePrinter,
) !void {
    @setEvalBranchQuota(100_000);

    switch (@typeInfo(ZigType)) {
        .@"struct" => |info| switch (info.layout) {
            .auto => @compileError(
                "Only packed or extern structs are supported: " ++ @typeName(ZigType),
            ),
            .@"packed" => try emit_packed_enum(
                printer,
                info,
                mapping,
                comptime java_type(std.meta.Int(.unsigned, @bitSizeOf(ZigType))),
            ),
            .@"extern" => try emit_batch(
                printer,
                info,
                mapping,
                @sizeOf(ZigType),
            ),
        },
        .@"enum" => try emit_enum(
            printer,
            ZigType,
            mapping,
            comptime java_type(std.meta.Int(.unsigned, @bitSizeOf(ZigType))),
        ),
        else => @compileError("Type cannot be represented: " ++ @typeName(ZigType)),
    }
}

fn printer_init(allocator: std.mem.Allocator, writer: *std.Io.Writer) SourceCodePrinter {
    return SourceCodePrinter.init(allocator, writer, .{
        .indent_width = 4,
        .indent_char = ' ',
        .comment_marker = "//",
    });
}

pub fn main(init: std.process.Init) !void {
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();

    const allocator = arena.allocator();

    var args = try init.minimal.args.iterateAllocator(allocator);
    defer args.deinit();
    assert(args.skip());
    const target_dir_path = args.next().?;
    assert(args.next() == null);

    var target_dir = try std.Io.Dir.cwd().openDir(init.io, target_dir_path, .{});
    defer target_dir.close(init.io);

    // Emit Java declarations.
    inline for (type_mappings) |type_mapping| {
        const ZigType = type_mapping[0];
        const mapping = type_mapping[1];

        var buffer: std.Io.Writer.Allocating = .init(allocator);
        var printer = printer_init(allocator, &buffer.writer);
        try generate_bindings(ZigType, mapping, &printer);

        try target_dir.writeFile(init.io, .{
            .sub_path = mapping.name ++ ".java",
            .data = buffer.written(),
        });
    }

    {
        var buffer: std.Io.Writer.Allocating = .init(allocator);
        var printer = printer_init(allocator, &buffer.writer);
        try printer.write_indented("package com.tigerbeetle;");
        try printer.write_empty_line();
        try printer.write_indented("interface TBClient {");
        printer.indent();
        try printer.print_indented("int SIZE = {};", .{@sizeOf(exports.tb_client_t)});
        try printer.print_indented("int ALIGNMENT = {};", .{@alignOf(exports.tb_client_t)});
        printer.dedent();
        try printer.write_indented("}");
        try target_dir.writeFile(init.io, .{
            .sub_path = "TBClient.java",
            .data = buffer.written(),
        });
    }
}
