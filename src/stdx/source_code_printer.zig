//! This file defines a printer for source code emitters.
//!
//! It encapsulates information regarding indents and comments, and exposes
//! methods for indenting and dedenting so users of the printer never need to
//! manually track the indent level.

const std = @import("std");
const assert = std.debug.assert;

pub const Casing = union(enum) {
    camel_case: Initialisms,
    pascal_case: Initialisms,
    snake_case,
    upper_case,
};

/// List of words that must be fully capitalized when casing as
/// PascalCase or camelCase.
///
/// For example, "xml" and "http" are initialisms, and would be
/// printed as `XMLHTTPRequest` in PascalCase and `xmlHTTPRequest` in
/// camelCase.
pub const Initialisms = struct {
    words: []const []const u8 = &.{},

    fn is_initialism(initialisms: Initialisms, word: []const u8) bool {
        for (initialisms.words) |match| {
            if (std.ascii.eqlIgnoreCase(word, match)) {
                return true;
            }
        }
        return false;
    }
};

/// Converts `input` to `casing` at comptime, without initialisms.
///
/// `input` can be in any casing. Words are split at each run of
/// non-alphanumeric characters, and where a lowercase letter or digit
/// comes before an uppercase letter.
///
/// For example, `create_accounts`, `CreateAccounts`, and `create accounts`
/// all split into `create` and `accounts`.
///
/// Runs of uppercase letters do not split: `HTTPServer` remains one word.
pub fn to_case(comptime input: []const u8, comptime casing: Casing) []const u8 {
    const result = comptime blk: {
        var output: [input.len * 2]u8 = undefined;
        const len = write_case(&output, input, casing);
        break :blk output[0..len].*;
    };
    return &result;
}

fn write_case(
    buffer: []u8,
    input: []const u8,
    casing: Casing,
) usize {
    assert(buffer.len >= input.len * 2);

    var len: usize = 0;
    var first = true;
    var words = Words.init(input);
    while (words.next()) |word| {
        switch (casing) {
            .snake_case, .upper_case => {
                if (!first) {
                    buffer[len] = '_';
                    len += 1;
                }
                for (word) |char| {
                    buffer[len] = if (casing == .upper_case)
                        std.ascii.toUpper(char)
                    else
                        std.ascii.toLower(char);
                    len += 1;
                }
            },
            inline .camel_case, .pascal_case => |initialisms| {
                const lowercase = first and casing == .camel_case;
                if (initialisms.is_initialism(word)) {
                    for (word) |char| {
                        buffer[len] = if (lowercase)
                            std.ascii.toLower(char)
                        else
                            std.ascii.toUpper(char);
                        len += 1;
                    }
                } else {
                    buffer[len] = if (lowercase)
                        std.ascii.toLower(word[0])
                    else
                        std.ascii.toUpper(word[0]);
                    @memcpy // Bypass tidy ban. The function runs at comptime.
                    (buffer[len + 1 ..][0 .. word.len - 1], word[1..]);
                    len += word.len;
                }
            },
        }
        first = false;
    }
    return len;
}

pub const Printer = struct {
    pub const Options = struct {
        indent_width: u32,
        indent_char: u8,
        comment_marker: []const u8,
        start_level: u32 = 0,
    };

    arena: std.mem.Allocator,
    writer: *std.Io.Writer,
    options: Options,
    level: u32,

    pub fn init(
        arena: std.mem.Allocator,
        writer: *std.Io.Writer,
        options: Options,
    ) Printer {
        return .{
            .arena = arena,
            .writer = writer,
            .options = options,
            .level = options.start_level,
        };
    }

    pub fn indent(printer: *Printer) void {
        printer.level += 1;
        assert(printer.level > printer.options.start_level);
    }

    pub fn dedent(printer: *Printer) void {
        assert(printer.level > printer.options.start_level);
        printer.level -= 1;
    }

    pub fn reset_indent(printer: *Printer) void {
        assert(printer.level >= printer.options.start_level);
        printer.level = printer.options.start_level;
    }

    // Starts a line the caller has to finish.
    pub fn write_indent(printer: Printer) !void {
        const width = printer.level * printer.options.indent_width;
        try printer.writer.splatByteAll(printer.options.indent_char, width);
    }

    // Used for alignment, not indenting.
    pub fn write_padding(printer: Printer, count: usize) !void {
        try printer.writer.splatByteAll(' ', count);
    }

    pub fn write(printer: Printer, bytes: []const u8) !void {
        try printer.writer.writeAll(bytes);
    }

    pub fn print(printer: Printer, comptime fmt: []const u8, args: anytype) !void {
        try printer.writer.print(fmt, args);
    }

    pub fn write_empty_line(printer: Printer) !void {
        try printer.write("\n");
    }

    pub fn write_indented(printer: Printer, bytes: []const u8) !void {
        try printer.write_indent();
        try printer.write(bytes);
        try printer.write("\n");
    }

    pub fn print_indented(
        printer: Printer,
        comptime fmt: []const u8,
        args: anytype,
    ) !void {
        try printer.write_indent();
        try printer.print(fmt ++ "\n", args);
    }

    pub fn string_alloc(
        printer: *Printer,
        comptime fmt: []const u8,
        args: anytype,
    ) ![]const u8 {
        return std.fmt.allocPrint(printer.arena, fmt, args);
    }

    pub fn to_case_alloc(
        printer: *Printer,
        input: []const u8,
        casing: Casing,
    ) ![]const u8 {
        const output = try printer.arena.alloc(u8, input.len * 2);
        const len = write_case(output, input, casing);
        return output[0..len];
    }
};

// Any run of characters that isn't alphanumeric is a word break for
// conversion purposes, as is a lowercase letter or digit followed by an
// uppercase letter.
const Words = struct {
    input: []const u8,
    index: usize = 0,

    fn init(input: []const u8) Words {
        return .{ .input = input };
    }

    pub fn next(words: *Words) ?[]const u8 {
        var start = words.index;
        while (start < words.input.len and !std.ascii.isAlphanumeric(words.input[start])) {
            start += 1;
        }

        if (start == words.input.len) {
            words.index = start;
            return null;
        }

        var end = start + 1;
        while (end < words.input.len and std.ascii.isAlphanumeric(words.input[end]) and
            !is_camel_boundary(words.input[end - 1], words.input[end]))
        {
            end += 1;
        }

        words.index = end;
        return words.input[start..end];
    }

    fn is_camel_boundary(previous: u8, current: u8) bool {
        return (std.ascii.isLower(previous) or std.ascii.isDigit(previous)) and
            std.ascii.isUpper(current);
    }
};

test "to_case" {
    try std.testing.expectEqualStrings("createAccounts", comptime to_case(
        "create_accounts",
        .{ .camel_case = .{} },
    ));
    try std.testing.expectEqualStrings("CreateTransfers", comptime to_case(
        "create_transfers",
        .{ .pascal_case = .{} },
    ));
    try std.testing.expectEqualStrings("GET_ACCOUNT_BALANCES", comptime to_case(
        "get_account_balances",
        .upper_case,
    ));
    try std.testing.expectEqualStrings("create_account_status", comptime to_case(
        "CreateAccountStatus",
        .snake_case,
    ));
    try std.testing.expectEqualStrings("tb_uint128_range_t", comptime to_case(
        "TbUint128Range_t",
        .snake_case,
    ));
}

test "to_case initialisms" {
    const initialisms: Initialisms = .{ .words = &.{ "id", "ok" } };
    try std.testing.expectEqualStrings("UserID", comptime to_case(
        "user_id",
        .{ .pascal_case = initialisms },
    ));
    try std.testing.expectEqualStrings("idOK", comptime to_case(
        "id_ok",
        .{ .camel_case = initialisms },
    ));
}

test "to_case_alloc" {
    var arena_instance = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_instance.deinit();

    const initialisms: Initialisms = .{ .words = &.{"id"} };

    var printer: Printer = .init(arena_instance.allocator(), undefined, .{
        .indent_width = 1,
        .indent_char = ' ',
        .comment_marker = "//",
    });
    try std.testing.expectEqualStrings(
        "created_by_id",
        try printer.to_case_alloc("createdById", .snake_case),
    );
    try std.testing.expectEqualStrings(
        "CREATED_BY_ID",
        try printer.to_case_alloc("CreatedById", .upper_case),
    );
    try std.testing.expectEqualStrings(
        "createdByID",
        try printer.to_case_alloc("created_by_id", .{ .camel_case = initialisms }),
    );
    try std.testing.expectEqualStrings(
        "CreatedByID",
        try printer.to_case_alloc("createdById", .{ .pascal_case = initialisms }),
    );
}
