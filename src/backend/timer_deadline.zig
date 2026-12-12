const std = @import("std");
const Timespec = std.posix.timespec;

/// Saturate at the last normalized instant representable by the loop clock.
pub fn after_ms(now: Timespec, delay_ms: u64) Timespec {
    const max: Timespec = .{ .sec = std.math.maxInt(isize), .nsec = std.time.ns_per_s - 1 };
    const sub_ms = delay_ms % std.time.ms_per_s;
    const ns = @as(u64, @intCast(now.nsec)) + sub_ms * std.time.ns_per_ms;
    const seconds = delay_ms / std.time.ms_per_s + ns / std.time.ns_per_s;
    const delta = std.math.cast(isize, seconds) orelse return max;
    return .{
        .sec = std.math.add(isize, now.sec, delta) catch return max,
        .nsec = @intCast(ns % std.time.ns_per_s),
    };
}

test "timer_carries_second at the exact boundary and saturation" {
    const now: Timespec = .{ .sec = 4, .nsec = 999_000_000 };
    try std.testing.expectEqual(now, after_ms(now, 0));
    try std.testing.expectEqual(Timespec{ .sec = 5, .nsec = 0 }, after_ms(now, 1));

    const max: Timespec = .{ .sec = std.math.maxInt(isize), .nsec = 999_999_999 };
    try std.testing.expectEqual(max, after_ms(max, 1));
}
