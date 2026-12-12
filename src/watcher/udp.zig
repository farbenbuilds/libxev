const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
const posix = std.posix;
const stream = @import("stream.zig");
const common = @import("common.zig");
const ThreadPool = @import("../ThreadPool.zig");
const net = @import("../posix.zig").net;
const xev_posix = @import("../posix.zig");

/// UDP client and server.
///
/// This is a "higher-level abstraction" in libxev. The goal of higher-level
/// abstractions in libxev are to make it easier to use specific functionality
/// with the event loop, but does not promise perfect flexibility or optimal
/// performance. In almost all cases, the abstraction is good enough. But,
/// if you have specific needs or want to push for the most optimal performance,
/// use the platform-specific Loop directly.
pub fn UDP(comptime xev: type) type {
    if (xev.dynamic) return UDPDynamic(xev);

    return switch (xev.backend) {
        // Supported, uses sendmsg/recvmsg exclusively
        .io_uring,
        .epoll,
        => UDPSendMsg(xev),

        // Supported, uses sendto/recvfrom
        .kqueue => UDPSendto(xev),

        // Supported with tweaks
        .iocp => UDPSendtoIOCP(xev),

        // Noop
        .wasi_poll => struct {},
    };
}

/// UDP implementation that uses sendto/recvfrom.
fn UDPSendto(comptime xev: type) type {
    return struct {
        const Self = @This();

        fd: posix.socket_t,

        /// See UDPSendMsg.State
        pub const State = struct {
            userdata: ?*anyopaque,
        };

        const S = stream.Stream(xev, Self, .{
            .close = true,
            .poll = true,
        });
        pub const close = S.close;
        pub const poll = S.poll;

        /// Initialize a new UDP with the family from the given address. Only
        /// the family is used, the actual address has no impact on the created
        /// resource.
        pub fn init(addr: std.Io.net.IpAddress) !Self {
            const posix_addr = net.Address.fromIpAddress(addr);
            return .{
                .fd = try xev_posix.socket(
                    posix_addr.any.family,
                    posix.SOCK.NONBLOCK | posix.SOCK.DGRAM | posix.SOCK.CLOEXEC,
                    0,
                ),
            };
        }

        /// Initialize a UDP socket from a file descriptor.
        pub fn initFd(fd: posix.socket_t) Self {
            return .{
                .fd = fd,
            };
        }

        /// Bind the address to the socket.
        pub fn bind(self: Self, addr: std.Io.net.IpAddress) !void {
            const posix_addr = net.Address.fromIpAddress(addr);
            try posix.setsockopt(self.fd, posix.SOL.SOCKET, posix.SO.REUSEPORT, &std.mem.toBytes(@as(c_int, 1)));
            try posix.setsockopt(self.fd, posix.SOL.SOCKET, posix.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1)));
            try xev_posix.bind(self.fd, &posix_addr.any, posix_addr.getOsSockLen());
        }

        /// Read from the socket. This performs a single read. The callback must
        /// requeue the read if additional reads want to be performed. Additional
        /// reads simultaneously can be queued by calling this multiple times. Note
        /// that depending on the backend, the reads can happen out of order.
        /// Errors (including cancellation) and readiness-only reads with an
        /// empty slice report 0.0.0.0:0 because no sender was received.
        pub fn read(
            self: Self,
            loop: *xev.Loop,
            c: *xev.Completion,
            s: *State,
            buf: xev.ReadBuffer,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *xev.Loop,
                c: *xev.Completion,
                s: *State,
                addr: std.Io.net.IpAddress,
                s: Self,
                b: xev.ReadBuffer,
                r: xev.ReadError!usize,
            ) xev.CallbackAction,
        ) void {
            s.* = .{
                .userdata = userdata,
            };

            switch (buf) {
                inline .slice, .array => {
                    c.* = .{
                        .op = .{
                            .recvfrom = .{
                                .fd = self.fd,
                                .buffer = buf,
                            },
                        },
                        .userdata = s,
                        .callback = (struct {
                            fn callback(
                                ud: ?*anyopaque,
                                l_inner: *xev.Loop,
                                c_inner: *xev.Completion,
                                r: xev.Result,
                            ) xev.CallbackAction {
                                const s_inner = @as(?*State, @ptrCast(@alignCast(ud))).?;
                                const op = &c_inner.op.recvfrom;
                                const received = if (r.recvfrom) |_|
                                    op.buffer != .slice or op.buffer.slice.len != 0
                                else |_|
                                    false;
                                const peer: std.Io.net.IpAddress = if (received)
                                    op.addr.toIpAddress()
                                else
                                    .{ .ip4 = .unspecified(0) };
                                return @call(.always_inline, cb, .{
                                    common.userdataValue(Userdata, s_inner.userdata),
                                    l_inner,
                                    c_inner,
                                    s_inner,
                                    peer,
                                    initFd(op.fd),
                                    op.buffer,
                                    r.recvfrom,
                                });
                            }
                        }).callback,
                    };

                    loop.add(c);
                },
            }
        }

        /// Write to the socket. This performs a single write. Additional writes
        /// can be queued by calling this multiple times. Note that depending on the
        /// backend, writes can happen out of order.
        pub fn write(
            self: Self,
            loop: *xev.Loop,
            c: *xev.Completion,
            s: *State,
            addr: std.Io.net.IpAddress,
            buf: xev.WriteBuffer,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *xev.Loop,
                c: *xev.Completion,
                s: *State,
                s: Self,
                b: xev.WriteBuffer,
                r: xev.WriteError!usize,
            ) xev.CallbackAction,
        ) void {
            const posix_addr = net.Address.fromIpAddress(addr);
            s.* = .{
                .userdata = userdata,
            };

            switch (buf) {
                inline .slice, .array => {
                    c.* = .{
                        .op = .{
                            .sendto = .{
                                .fd = self.fd,
                                .buffer = buf,
                                .addr = posix_addr,
                            },
                        },
                        .userdata = s,
                        .callback = (struct {
                            fn callback(
                                ud: ?*anyopaque,
                                l_inner: *xev.Loop,
                                c_inner: *xev.Completion,
                                r: xev.Result,
                            ) xev.CallbackAction {
                                const s_inner = @as(?*State, @ptrCast(@alignCast(ud))).?;
                                return @call(.always_inline, cb, .{
                                    common.userdataValue(Userdata, s_inner.userdata),
                                    l_inner,
                                    c_inner,
                                    s_inner,
                                    initFd(c_inner.op.sendto.fd),
                                    c_inner.op.sendto.buffer,
                                    r.sendto,
                                });
                            }
                        }).callback,
                    };

                    loop.add(c);
                },
            }
        }

        const ReadProbe = struct {
            reads: usize = 0,
            rearm_once: bool = false,
            cancels: usize = 0,
            result: xev.ReadError!usize = undefined,
            peer: std.Io.net.IpAddress = undefined,
            cancel_error: ?xev.CancelError = null,

            fn received(
                userdata: ?*ReadProbe,
                _: *xev.Loop,
                completion: *xev.Completion,
                _: *State,
                peer: std.Io.net.IpAddress,
                _: Self,
                _: xev.ReadBuffer,
                result: xev.ReadError!usize,
            ) xev.CallbackAction {
                const probe = userdata.?;
                probe.reads += 1;
                probe.result = result;
                probe.peer = peer;
                if (probe.rearm_once and probe.reads == 1) {
                    // Simulate a previous receive returning a shorter address.
                    completion.op.recvfrom.addr_size = @sizeOf(posix.sockaddr.in);
                    @memset(std.mem.asBytes(&completion.op.recvfrom.addr), 0);
                    return .rearm;
                }
                return .disarm;
            }

            fn canceled(userdata: ?*anyopaque, _: *xev.Loop, _: *xev.Completion, result: xev.Result) xev.CallbackAction {
                const probe: *ReadProbe = @ptrCast(@alignCast(userdata.?));
                probe.cancels += 1;
                result.cancel catch |err| {
                    probe.cancel_error = err;
                };
                return .disarm;
            }

            fn local_address(socket: Self) !net.Address {
                var address: net.Address = undefined;
                var len: posix.socklen_t = @sizeOf(net.Address);
                try xev_posix.getsockname(socket.fd, &address.any, &len);
                return address;
            }
        };

        test "kqueue_udp_cancel_without_datagram" {
            const testing = std.testing;
            var loop = try xev.Loop.init(.{});
            defer loop.deinit();
            const address: std.Io.net.IpAddress = .{ .ip4 = .loopback(0) };
            const server = try Self.init(address);
            defer xev_posix.close(server.fd);
            try server.bind(address);

            var probe: ReadProbe = .{};
            var target: xev.Completion = undefined;
            var state: State = undefined;
            var buf: [1]u8 = undefined;
            server.read(&loop, &target, &state, .{ .slice = &buf }, ReadProbe, &probe, ReadProbe.received);
            // No syscall will populate the peer. Make stale storage deterministic.
            target.op.recvfrom.addr = std.mem.zeroes(net.Address);
            try loop.submit();
            try testing.expectEqual(1, loop.active);
            try testing.expect(target.result == null);

            var cancel: xev.Completion = .{
                .op = .{ .cancel = .{ .c = &target } },
                .callback = ReadProbe.canceled,
                .userdata = &probe,
            };
            loop.add(&cancel);
            try loop.run(.no_wait);
            try testing.expectEqual(1, probe.reads);
            try testing.expectError(error.Canceled, probe.result);
            try testing.expectEqual(std.Io.net.IpAddress{ .ip4 = .unspecified(0) }, probe.peer);
            try testing.expectEqual(1, probe.cancels);
            try testing.expect(probe.cancel_error == null);
            try testing.expectEqual(0, loop.active);
            try testing.expect(loop.submissions.empty());
            try testing.expect(loop.completions.empty());
            try testing.expect(target.state() == .dead);
            try testing.expect(cancel.state() == .dead);
        }

        test "kqueue_udp_ipv6_datagram_preserves_peer" {
            const testing = std.testing;
            var loop = try xev.Loop.init(.{});
            defer loop.deinit();
            const address: std.Io.net.IpAddress = .{ .ip6 = .loopback(0) };
            const server = try Self.init(address);
            defer xev_posix.close(server.fd);
            try server.bind(address);
            const client = try Self.init(address);
            defer xev_posix.close(client.fd);
            try client.bind(address);
            const destination = try ReadProbe.local_address(server);
            const source = (try ReadProbe.local_address(client)).toIpAddress();
            try testing.expect(source.ip6.port != 0);
            try testing.expectEqual(address.ip6.bytes, source.ip6.bytes);

            var buf: [4]u8 = undefined;
            for ([_]xev.ReadBuffer{ .{ .array = undefined }, .{ .slice = &buf } }) |buffer| {
                var probe: ReadProbe = .{ .rearm_once = true };
                var target: xev.Completion = undefined;
                var state: State = undefined;
                server.read(&loop, &target, &state, buffer, ReadProbe, &probe, ReadProbe.received);
                for ([_][]const u8{ "peer", "next" }, 1..) |payload, count| {
                    try loop.submit();
                    try testing.expectEqual(payload.len, try xev_posix.sendto(client.fd, payload, 0, &destination.any, destination.getOsSockLen()));
                    var pending = [_]posix.pollfd{.{ .fd = server.fd, .events = posix.POLL.IN, .revents = 0 }};
                    try testing.expectEqual(1, try posix.poll(&pending, 5000));
                    try testing.expect(pending[0].revents & posix.POLL.IN != 0);
                    try loop.run(.no_wait);
                    try testing.expectEqual(count, probe.reads);
                    try testing.expectEqual(payload.len, try probe.result);
                    try testing.expectEqual(source.ip6.bytes, probe.peer.ip6.bytes);
                    try testing.expectEqual(source.ip6.port, probe.peer.ip6.port);
                    const data = switch (target.op.recvfrom.buffer) {
                        .slice => |slice| slice,
                        .array => |*array| array[0..payload.len],
                    };
                    try testing.expectEqualStrings(payload, data);
                }
                try testing.expectEqual(@sizeOf(posix.sockaddr.in6), target.op.recvfrom.addr_size);
                try testing.expectEqual(0, loop.active);
                try testing.expect(target.state() == .dead);
            }
        }

        test "kqueue_udp_datagram_preserves_peer" {
            const testing = std.testing;
            var loop = try xev.Loop.init(.{});
            defer loop.deinit();
            const address: std.Io.net.IpAddress = .{ .ip4 = .loopback(0) };
            const server = try Self.init(address);
            defer xev_posix.close(server.fd);
            try server.bind(address);
            const client = try Self.init(address);
            defer xev_posix.close(client.fd);
            try client.bind(address);
            const destination = try ReadProbe.local_address(server);
            const source = try ReadProbe.local_address(client);

            var probe: ReadProbe = .{};
            var target: xev.Completion = undefined;
            var state: State = undefined;
            server.read(&loop, &target, &state, .{ .slice = &.{} }, ReadProbe, &probe, ReadProbe.received);
            // Readiness leaves the address untouched. Seed a stale peer to detect accidental reuse.
            target.op.recvfrom.addr = source;
            try loop.submit();
            try testing.expectEqual(4, try xev_posix.sendto(client.fd, "peer", 0, &destination.any, destination.getOsSockLen()));
            var pending = [_]posix.pollfd{.{ .fd = server.fd, .events = posix.POLL.IN, .revents = 0 }};
            try testing.expectEqual(1, try posix.poll(&pending, 5000));
            try testing.expect(pending[0].revents & posix.POLL.IN != 0);
            try loop.run(.no_wait);
            try testing.expectEqual(1, probe.reads);
            try testing.expect(try probe.result > 0);
            try testing.expectEqual(std.Io.net.IpAddress{ .ip4 = .unspecified(0) }, probe.peer);
            try testing.expectEqual(0, loop.active);
            try testing.expect(target.state() == .dead);

            // The original packet must still be queued with its real sender.
            var buf: [4]u8 = undefined;
            server.read(&loop, &target, &state, .{ .slice = &buf }, ReadProbe, &probe, ReadProbe.received);
            try loop.run(.no_wait);
            try testing.expectEqual(2, probe.reads);
            try testing.expectEqual(4, try probe.result);
            try testing.expectEqualStrings("peer", &buf);
            try testing.expectEqual(source.toIpAddress(), probe.peer);
            try testing.expectEqual(0, loop.active);
        }

        test {
            _ = UDPTests(xev, Self);
        }
    };
}

/// UDP implementation that uses sendto/recvfrom.
fn UDPSendtoIOCP(comptime xev: type) type {
    return struct {
        const Self = @This();
        const windows = @import("../windows.zig");

        fd: windows.HANDLE,

        /// See UDPSendMsg.State
        pub const State = struct {
            userdata: ?*anyopaque,
        };

        const S = stream.Stream(xev, Self, .{
            .close = true,
        });
        pub const close = S.close;

        /// Initialize a new UDP with the family from the given address. Only
        /// the family is used, the actual address has no impact on the created
        /// resource.
        pub fn init(addr: std.Io.net.IpAddress) !Self {
            const posix_addr = net.Address.fromIpAddress(addr);
            const socket = try windows.WSASocketW(posix_addr.any.family, windows.ws2_32.SOCK.DGRAM, 0, null, 0, windows.ws2_32.WSA_FLAG_OVERLAPPED);

            return .{
                .fd = socket,
            };
        }

        /// Initialize a UDP socket from a file descriptor.
        pub fn initFd(fd: windows.HANDLE) Self {
            return .{
                .fd = fd,
            };
        }

        /// Bind the address to the socket.
        pub fn bind(self: Self, addr: std.Io.net.IpAddress) !void {
            const posix_addr = net.Address.fromIpAddress(addr);
            const socket = @as(windows.ws2_32.SOCKET, @ptrCast(self.fd));
            if (windows.ws2_32.setsockopt(socket, windows.ws2_32.SOL.SOCKET, windows.ws2_32.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1)), @sizeOf(c_int)) != 0) return error.Unexpected;
            if (windows.ws2_32.bind(socket, &posix_addr.any, @as(i32, @intCast(posix_addr.getOsSockLen()))) != 0) return error.Unexpected;
        }

        /// Read from the socket. This performs a single read. The callback must
        /// requeue the read if additional reads want to be performed. Additional
        /// reads simultaneously can be queued by calling this multiple times. Note
        /// that depending on the backend, the reads can happen out of order.
        ///
        /// TODO(mitchellh): a way to receive the remote addr
        pub fn read(
            self: Self,
            loop: *xev.Loop,
            c: *xev.Completion,
            s: *State,
            buf: xev.ReadBuffer,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *xev.Loop,
                c: *xev.Completion,
                s: *State,
                addr: std.Io.net.IpAddress,
                s: Self,
                b: xev.ReadBuffer,
                r: xev.ReadError!usize,
            ) xev.CallbackAction,
        ) void {
            s.* = .{
                .userdata = userdata,
            };

            switch (buf) {
                inline .slice, .array => {
                    c.* = .{
                        .op = .{
                            .recvfrom = .{
                                .fd = self.fd,
                                .buffer = buf,
                            },
                        },
                        .userdata = s,
                        .callback = (struct {
                            fn callback(
                                ud: ?*anyopaque,
                                l_inner: *xev.Loop,
                                c_inner: *xev.Completion,
                                r: xev.Result,
                            ) xev.CallbackAction {
                                const s_inner: *State = @ptrCast(@alignCast(ud.?));
                                // Empty datagrams still have a sender.
                                const peer: std.Io.net.IpAddress = if (r.recvfrom) |_|
                                    c_inner.op.recvfrom.addr.toIpAddress()
                                else |_|
                                    .{ .ip4 = .unspecified(0) };
                                return @call(.always_inline, cb, .{
                                    common.userdataValue(Userdata, s_inner.userdata),
                                    l_inner,
                                    c_inner,
                                    s_inner,
                                    peer,
                                    initFd(c_inner.op.recvfrom.fd),
                                    c_inner.op.recvfrom.buffer,
                                    r.recvfrom,
                                });
                            }
                        }).callback,
                    };

                    loop.add(c);
                },
            }
        }

        /// Write to the socket. This performs a single write. Additional writes
        /// can be queued by calling this multiple times. Note that depending on the
        /// backend, writes can happen out of order.
        pub fn write(
            self: Self,
            loop: *xev.Loop,
            c: *xev.Completion,
            s: *State,
            addr: std.Io.net.IpAddress,
            buf: xev.WriteBuffer,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *xev.Loop,
                c: *xev.Completion,
                s: *State,
                s: Self,
                b: xev.WriteBuffer,
                r: xev.WriteError!usize,
            ) xev.CallbackAction,
        ) void {
            const posix_addr = net.Address.fromIpAddress(addr);
            s.* = .{
                .userdata = userdata,
            };

            switch (buf) {
                inline .slice, .array => {
                    c.* = .{
                        .op = .{
                            .sendto = .{
                                .fd = self.fd,
                                .buffer = buf,
                                .addr = posix_addr,
                            },
                        },
                        .userdata = s,
                        .callback = (struct {
                            fn callback(
                                ud: ?*anyopaque,
                                l_inner: *xev.Loop,
                                c_inner: *xev.Completion,
                                r: xev.Result,
                            ) xev.CallbackAction {
                                const s_inner: *State = @ptrCast(@alignCast(ud.?));
                                return @call(.always_inline, cb, .{
                                    common.userdataValue(Userdata, s_inner.userdata),
                                    l_inner,
                                    c_inner,
                                    s_inner,
                                    initFd(c_inner.op.sendto.fd),
                                    c_inner.op.sendto.buffer,
                                    r.sendto,
                                });
                            }
                        }).callback,
                    };

                    loop.add(c);
                },
            }
        }

        const ReadProbe = struct {
            reads: usize = 0,
            result: xev.ReadError!usize = undefined,
            peer: std.Io.net.IpAddress = undefined,

            cancels: usize = 0,
            cancel_result: xev.CancelError!void = undefined,
            rearm_once: bool = false,
            first_peer: std.Io.net.IpAddress = undefined,
            first_result: xev.ReadError!usize = undefined,

            fn received(
                userdata: ?*ReadProbe,
                _: *xev.Loop,
                completion: *xev.Completion,
                _: *State,
                peer: std.Io.net.IpAddress,
                _: Self,
                _: xev.ReadBuffer,
                result: xev.ReadError!usize,
            ) xev.CallbackAction {
                const probe = userdata.?;
                probe.reads += 1;
                probe.result = result;
                probe.peer = peer;
                if (!probe.rearm_once or probe.reads != 1) return .disarm;
                probe.first_peer = peer;
                probe.first_result = result;
                _ = result catch return .disarm;
                // A prior receive can leave a shorter length and stale peer.
                completion.op.recvfrom.addr_size = @sizeOf(posix.sockaddr.in);
                @memset(std.mem.asBytes(&completion.op.recvfrom.addr), 0xa5);
                return .rearm;
            }

            fn canceled(userdata: ?*anyopaque, _: *xev.Loop, _: *xev.Completion, result: xev.Result) xev.CallbackAction {
                const probe: *ReadProbe = @ptrCast(@alignCast(userdata.?));
                probe.cancels += 1;
                probe.cancel_result = result.cancel;
                return .disarm;
            }

            fn local_address(socket: Self) !net.Address {
                var addr: net.Address = undefined;
                var len: i32 = @sizeOf(net.Address);
                if (windows.ws2_32.getsockname(@ptrCast(socket.fd), &addr.any, &len) != 0) return error.GetSockNameFailed;
                return addr;
            }

            fn datagrams(address: std.Io.net.IpAddress) !void {
                const testing = std.testing;
                var loop = try xev.Loop.init(.{});
                defer loop.deinit();
                const server = try Self.init(address);
                defer assert(windows.ws2_32.closesocket(@ptrCast(server.fd)) == 0);
                try server.bind(address);
                const client = try Self.init(address);
                defer assert(windows.ws2_32.closesocket(@ptrCast(client.fd)) == 0);
                try client.bind(address);
                const dest = try local_address(server);
                const source = (try local_address(client)).toIpAddress();

                var byte = [_]u8{0x42};
                for (0..2) |len| {
                    var buffers = [_]windows.WSABUF{.{ .buf = &byte, .len = @intCast(len) }};
                    var sent: u32 = undefined;
                    const rc = windows.ws2_32.WSASendTo(
                        @ptrCast(client.fd),
                        &buffers,
                        1,
                        &sent,
                        0,
                        &dest.any,
                        @intCast(dest.getOsSockLen()),
                        null,
                        null,
                    );
                    if (rc != 0) return error.SendFailed;
                    try testing.expectEqual(len, sent);
                }

                var probe: ReadProbe = .{ .rearm_once = true };
                var target: xev.Completion = undefined;
                var state: State = undefined;
                var buf: [1]u8 = undefined;
                server.read(&loop, &target, &state, .{ .slice = &buf }, ReadProbe, &probe, ReadProbe.received);
                try loop.run(.until_done);
                try testing.expect(probe.reads >= 1);
                try testing.expectEqual(0, try probe.first_result);
                try testing.expectEqual(source, probe.first_peer);
                try testing.expectEqual(2, probe.reads);
                try testing.expectEqual(1, try probe.result);
                try testing.expectEqual(source, probe.peer);
                try testing.expectEqual(byte, buf);
                try testing.expect(target.state() == .dead);
            }
        };

        test "iocp_udp_ipv4_datagrams" {
            try ReadProbe.datagrams(.{ .ip4 = .loopback(0) });
        }

        test "iocp_udp_ipv6_datagrams" {
            try ReadProbe.datagrams(.{ .ip6 = .loopback(0) });
        }

        test "iocp_udp_cancel_active_receive" {
            const testing = std.testing;
            var loop = try xev.Loop.init(.{});
            defer loop.deinit();
            const address: std.Io.net.IpAddress = .{ .ip4 = .loopback(0) };
            const server = try Self.init(address);
            defer assert(windows.ws2_32.closesocket(@ptrCast(server.fd)) == 0);
            try server.bind(address);
            var probe: ReadProbe = .{};
            var target: xev.Completion = undefined;
            var state: State = undefined;
            var buf: [1]u8 = undefined;
            server.read(&loop, &target, &state, .{ .slice = &buf }, ReadProbe, &probe, ReadProbe.received);
            @memset(std.mem.asBytes(&target.op.recvfrom.addr), 0xa5);
            try loop.submit();
            const pending = target.state() == .active and target.result == null and loop.active == 1;
            var cancel: xev.Completion = .{
                .op = .{ .cancel = .{ .c = &target } },
                .callback = ReadProbe.canceled,
                .userdata = &probe,
            };
            loop.add(&cancel);
            try loop.run(.until_done);
            try testing.expect(pending);
            try testing.expectEqual(1, probe.reads);
            try testing.expectError(error.Canceled, probe.result);
            try testing.expectEqual(std.Io.net.IpAddress{ .ip4 = .unspecified(0) }, probe.peer);
            try testing.expectEqual(1, probe.cancels);
            try probe.cancel_result;
            try testing.expectEqual(0, loop.active);
            try testing.expect(loop.cancellations.empty());
            try testing.expect(target.state() == .dead);
            try testing.expect(cancel.state() == .dead);
        }

        test "iocp_udp_failed_receive_ignores_peer" {
            const testing = std.testing;
            var loop = try xev.Loop.init(.{});
            defer loop.deinit();
            var probe: ReadProbe = .{};
            var target: xev.Completion = undefined;
            var state: State = undefined;
            var buf: [1]u8 = undefined;
            const server = initFd(@ptrFromInt(4));
            server.read(&loop, &target, &state, .{ .slice = &buf }, ReadProbe, &probe, ReadProbe.received);
            // Simulate failure before Winsock writes the source address.
            @memset(std.mem.asBytes(&target.op.recvfrom.addr), 0xa5);
            const action = target.callback(target.userdata, &loop, &target, .{ .recvfrom = error.Canceled });
            try testing.expectEqual(.disarm, action);
            try testing.expectEqual(1, probe.reads);
            try testing.expectError(error.Canceled, probe.result);
            try testing.expectEqual(std.Io.net.IpAddress{ .ip4 = .unspecified(0) }, probe.peer);
        }

        test {
            _ = UDPTests(xev, Self);
        }
    };
}

/// UDP implementation that uses sendmsg/recvmsg
fn UDPSendMsg(comptime xev: type) type {
    return struct {
        const Self = @This();

        const linux = std.os.linux;

        fd: posix.socket_t,

        /// UDP requires some extra state to perform operations. The state is
        /// opaque. This isn't part of xev.Completion because it is relatively
        /// large and would force ALL operations (not just UDP) to have a relatively
        /// large structure size and we didn't want to pay that cost.
        pub const State = struct {
            userdata: ?*anyopaque = null,
            op: union {
                recv: struct {
                    buf: xev.ReadBuffer,
                    addr_buffer: std.posix.sockaddr.storage = undefined,
                    msghdr: linux.msghdr,
                    iov: [1]posix.iovec,
                },

                send: struct {
                    buf: xev.WriteBuffer,
                    addr: net.Address,
                    msghdr: linux.msghdr_const,
                    iov: [1]posix.iovec_const,
                },
            },
        };

        const S = stream.Stream(xev, Self, .{
            .close = true,
            .poll = true,
        });
        pub const close = S.close;
        pub const poll = S.poll;

        /// Initialize a new UDP with the family from the given address. Only
        /// the family is used, the actual address has no impact on the created
        /// resource.
        pub fn init(addr: std.Io.net.IpAddress) !Self {
            const posix_addr = net.Address.fromIpAddress(addr);
            // On io_uring we don't use non-blocking sockets because we may
            // just get EAGAIN over and over from completions.
            const flags = flags: {
                var flags: u32 = posix.SOCK.DGRAM | posix.SOCK.CLOEXEC;
                if (xev.backend != .io_uring) flags |= posix.SOCK.NONBLOCK;
                break :flags flags;
            };

            return .{
                .fd = try xev_posix.socket(posix_addr.any.family, flags, 0),
            };
        }

        /// Initialize a UDP socket from a file descriptor.
        pub fn initFd(fd: posix.socket_t) Self {
            return .{
                .fd = fd,
            };
        }

        /// Bind the address to the socket.
        pub fn bind(self: Self, addr: std.Io.net.IpAddress) !void {
            const posix_addr = net.Address.fromIpAddress(addr);
            try posix.setsockopt(self.fd, posix.SOL.SOCKET, posix.SO.REUSEPORT, &std.mem.toBytes(@as(c_int, 1)));
            try posix.setsockopt(self.fd, posix.SOL.SOCKET, posix.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1)));
            try xev_posix.bind(self.fd, &posix_addr.any, posix_addr.getOsSockLen());
        }

        /// Read from the socket. This performs a single read. The callback must
        /// requeue the read if additional reads want to be performed. Additional
        /// reads simultaneously can be queued by calling this multiple times. Note
        /// that depending on the backend, the reads can happen out of order.
        pub fn read(
            self: Self,
            loop: *xev.Loop,
            c: *xev.Completion,
            s: *State,
            buf: xev.ReadBuffer,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *xev.Loop,
                c: *xev.Completion,
                s: *State,
                addr: std.Io.net.IpAddress,
                s: Self,
                b: xev.ReadBuffer,
                r: xev.ReadError!usize,
            ) xev.CallbackAction,
        ) void {
            s.op = .{ .recv = undefined };
            s.* = .{
                .userdata = userdata,
                .op = .{
                    .recv = .{
                        .buf = buf,
                        .msghdr = .{
                            .name = @ptrCast(&s.op.recv.addr_buffer),
                            .namelen = @sizeOf(@TypeOf(s.op.recv.addr_buffer)),
                            .iov = &s.op.recv.iov,
                            .iovlen = 1,
                            .control = null,
                            .controllen = 0,
                            .flags = 0,
                        },
                        .iov = undefined,
                    },
                },
            };

            switch (s.op.recv.buf) {
                .slice => |v| {
                    s.op.recv.iov[0] = .{
                        .base = v.ptr,
                        .len = v.len,
                    };
                },

                .array => |*arr| {
                    s.op.recv.iov[0] = .{
                        .base = arr,
                        .len = arr.len,
                    };
                },
            }

            c.* = .{
                .op = .{
                    .recvmsg = .{
                        .fd = self.fd,
                        .msghdr = &s.op.recv.msghdr,
                    },
                },

                .userdata = s,
                .callback = (struct {
                    fn callback(
                        ud: ?*anyopaque,
                        l_inner: *xev.Loop,
                        c_inner: *xev.Completion,
                        r: xev.Result,
                    ) xev.CallbackAction {
                        const s_inner = @as(?*State, @ptrCast(@alignCast(ud))).?;
                        return @call(.always_inline, cb, .{
                            common.userdataValue(Userdata, s_inner.userdata),
                            l_inner,
                            c_inner,
                            s_inner,
                            net.Address.initPosix(@ptrCast(&s_inner.op.recv.addr_buffer)).toIpAddress(),
                            initFd(c_inner.op.recvmsg.fd),
                            s_inner.op.recv.buf,
                            if (r.recvmsg) |v| v else |err| err,
                        });
                    }
                }).callback,
            };

            // If we're dup-ing, then we ask the backend to manage the fd.
            switch (xev.backend) {
                .io_uring,
                .kqueue,
                .wasi_poll,
                .iocp,
                => {},

                .epoll => c.flags.dup = true,
            }

            loop.add(c);
        }

        /// Write to the socket. This performs a single write. Additional writes
        /// can be queued by calling this multiple times. Note that depending on the
        /// backend, writes can happen out of order.
        pub fn write(
            self: Self,
            loop: *xev.Loop,
            c: *xev.Completion,
            s: *State,
            addr: std.Io.net.IpAddress,
            buf: xev.WriteBuffer,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *xev.Loop,
                c: *xev.Completion,
                s: *State,
                s: Self,
                b: xev.WriteBuffer,
                r: xev.WriteError!usize,
            ) xev.CallbackAction,
        ) void {
            const posix_addr = net.Address.fromIpAddress(addr);
            // Set the active field for runtime safety
            s.op = .{ .send = undefined };
            s.* = .{
                .userdata = userdata,
                .op = .{
                    .send = .{
                        .addr = posix_addr,
                        .buf = buf,
                        .msghdr = .{
                            .name = &s.op.send.addr.any,
                            .namelen = posix_addr.getOsSockLen(),
                            .iov = &s.op.send.iov,
                            .iovlen = 1,
                            .control = null,
                            .controllen = 0,
                            .flags = 0,
                        },
                        .iov = undefined,
                    },
                },
            };

            switch (s.op.send.buf) {
                .slice => |v| {
                    s.op.send.iov[0] = .{
                        .base = v.ptr,
                        .len = v.len,
                    };
                },

                .array => |*arr| {
                    s.op.send.iov[0] = .{
                        .base = &arr.array,
                        .len = arr.len,
                    };
                },
            }

            // On backends like epoll, you watch file descriptors for
            // specific events. Our implementation doesn't merge multiple
            // completions for a single fd, so we have to dup the fd. This
            // means we use more fds than we could optimally. This isn't a
            // problem with io_uring.

            c.* = .{
                .op = .{
                    .sendmsg = .{
                        .fd = self.fd,
                        .msghdr = &s.op.send.msghdr,
                    },
                },

                .userdata = s,
                .callback = (struct {
                    fn callback(
                        ud: ?*anyopaque,
                        l_inner: *xev.Loop,
                        c_inner: *xev.Completion,
                        r: xev.Result,
                    ) xev.CallbackAction {
                        const s_inner = @as(?*State, @ptrCast(@alignCast(ud))).?;
                        return @call(.always_inline, cb, .{
                            common.userdataValue(Userdata, s_inner.userdata),
                            l_inner,
                            c_inner,
                            s_inner,
                            initFd(c_inner.op.sendmsg.fd),
                            s_inner.op.send.buf,
                            if (r.sendmsg) |v| v else |err| err,
                        });
                    }
                }).callback,
            };

            // If we're dup-ing, then we ask the backend to manage the fd.
            switch (xev.backend) {
                .io_uring,
                .kqueue,
                .wasi_poll,
                .iocp,
                => {},

                .epoll => c.flags.dup = true,
            }

            loop.add(c);
        }

        test {
            _ = UDPTests(xev, Self);
        }
    };
}

fn UDPDynamic(comptime xev: type) type {
    return struct {
        const Self = @This();
        const FdType = if (builtin.os.tag == .windows)
            std.os.windows.HANDLE
        else
            posix.socket_t;

        backend: Union,

        pub const Union = xev.Union(&.{"UDP"});
        pub const State = xev.Union(&.{ "UDP", "State" });

        const S = stream.Stream(xev, Self, .{
            .close = true,
            .poll = true,
            .type = "UDP",
        });
        pub const close = S.close;
        pub const poll = S.poll;

        pub fn init(addr: std.Io.net.IpAddress) !Self {
            return .{ .backend = switch (xev.backend) {
                inline else => |tag| backend: {
                    const api = (comptime xev.superset(tag)).Api();
                    break :backend @unionInit(
                        Union,
                        @tagName(tag),
                        try api.UDP.init(addr),
                    );
                },
            } };
        }

        pub fn initFd(fdvalue: std.posix.pid_t) Self {
            return .{ .backend = switch (xev.backend) {
                inline else => |tag| backend: {
                    const api = (comptime xev.superset(tag)).Api();
                    break :backend @unionInit(
                        Union,
                        @tagName(tag),
                        api.UDP.initFd(fdvalue),
                    );
                },
            } };
        }

        pub fn bind(self: Self, addr: std.Io.net.IpAddress) !void {
            switch (xev.backend) {
                inline else => |tag| try @field(
                    self.backend,
                    @tagName(tag),
                ).bind(addr),
            }
        }

        pub fn fd(self: Self) FdType {
            switch (xev.backend) {
                inline else => |tag| return @field(
                    self.backend,
                    @tagName(tag),
                ).fd,
            }
        }

        pub fn read(
            self: Self,
            loop: *xev.Loop,
            c: *xev.Completion,
            s: *State,
            buf: xev.ReadBuffer,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *xev.Loop,
                c: *xev.Completion,
                s: *State,
                addr: std.Io.net.IpAddress,
                s: Self,
                b: xev.ReadBuffer,
                r: xev.ReadError!usize,
            ) xev.CallbackAction,
        ) void {
            switch (xev.backend) {
                inline else => |tag| {
                    const api = (comptime xev.superset(tag)).Api();
                    const api_cb = (struct {
                        fn callback(
                            ud_inner: ?*Userdata,
                            l_inner: *api.Loop,
                            c_inner: *api.Completion,
                            st_inner: *api.UDP.State,
                            addr_inner: std.Io.net.IpAddress,
                            s_inner: api.UDP,
                            b_inner: api.ReadBuffer,
                            r_inner: api.ReadError!usize,
                        ) xev.CallbackAction {
                            return cb(
                                ud_inner,
                                @fieldParentPtr("backend", @as(
                                    *xev.Loop.Union,
                                    @fieldParentPtr(@tagName(tag), l_inner),
                                )),
                                @fieldParentPtr("value", @as(
                                    *xev.Completion.Union,
                                    @fieldParentPtr(@tagName(tag), c_inner),
                                )),
                                @fieldParentPtr(
                                    @tagName(tag),
                                    st_inner,
                                ),
                                addr_inner,
                                Self.initFd(s_inner.fd),
                                xev.ReadBuffer.fromBackend(tag, b_inner),
                                r_inner,
                            );
                        }
                    }).callback;

                    c.ensureTag(tag);
                    s.* = @unionInit(State, @tagName(tag), undefined);

                    @field(
                        self.backend,
                        @tagName(tag),
                    ).read(
                        &@field(loop.backend, @tagName(tag)),
                        &@field(c.value, @tagName(tag)),
                        &@field(s, @tagName(tag)),
                        buf.toBackend(tag),
                        Userdata,
                        userdata,
                        api_cb,
                    );
                },
            }
        }

        pub fn write(
            self: Self,
            loop: *xev.Loop,
            c: *xev.Completion,
            s: *State,
            addr: std.Io.net.IpAddress,
            buf: xev.WriteBuffer,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *xev.Loop,
                c: *xev.Completion,
                s: *State,
                s: Self,
                b: xev.WriteBuffer,
                r: xev.WriteError!usize,
            ) xev.CallbackAction,
        ) void {
            switch (xev.backend) {
                inline else => |tag| {
                    const api = (comptime xev.superset(tag)).Api();
                    const api_cb = (struct {
                        fn callback(
                            ud_inner: ?*Userdata,
                            l_inner: *api.Loop,
                            c_inner: *api.Completion,
                            st_inner: *api.UDP.State,
                            s_inner: api.UDP,
                            b_inner: api.WriteBuffer,
                            r_inner: api.WriteError!usize,
                        ) xev.CallbackAction {
                            return cb(
                                ud_inner,
                                @fieldParentPtr("backend", @as(
                                    *xev.Loop.Union,
                                    @fieldParentPtr(@tagName(tag), l_inner),
                                )),
                                @fieldParentPtr("value", @as(
                                    *xev.Completion.Union,
                                    @fieldParentPtr(@tagName(tag), c_inner),
                                )),
                                @fieldParentPtr(
                                    @tagName(tag),
                                    st_inner,
                                ),
                                Self.initFd(s_inner.fd),
                                xev.WriteBuffer.fromBackend(tag, b_inner),
                                r_inner,
                            );
                        }
                    }).callback;

                    c.ensureTag(tag);
                    s.* = @unionInit(State, @tagName(tag), undefined);

                    @field(
                        self.backend,
                        @tagName(tag),
                    ).write(
                        &@field(loop.backend, @tagName(tag)),
                        &@field(c.value, @tagName(tag)),
                        &@field(s, @tagName(tag)),
                        addr,
                        buf.toBackend(tag),
                        Userdata,
                        userdata,
                        api_cb,
                    );
                },
            }
        }

        test {
            _ = UDPTests(xev, Self);
        }
    };
}

fn UDPTests(comptime xev: type, comptime Impl: type) type {
    return struct {
        test "UDP: Stream decls" {
            if (!@hasDecl(Impl, "S")) return;
            const Stream = Impl.S;
            inline for (@typeInfo(Stream).@"struct".decls) |decl| {
                const Decl = @TypeOf(@field(Stream, decl.name));
                if (Decl == void) continue;
                if (!@hasDecl(Impl, decl.name)) {
                    @compileError("missing decl: " ++ decl.name);
                }
            }
        }

        test "UDP: read/write" {
            if (builtin.os.tag == .freebsd) return error.SkipZigTest;
            const testing = std.testing;

            var tpool = ThreadPool.init(.{});
            defer tpool.deinit();
            defer tpool.shutdown();
            var loop = try xev.Loop.init(.{ .thread_pool = &tpool });
            defer loop.deinit();

            const address = try std.Io.net.IpAddress.parse("127.0.0.1", 3132);
            const server = try Impl.init(address);
            const client = try Impl.init(address);

            // Bind / Recv
            try server.bind(address);
            var c_read: xev.Completion = undefined;
            var s_read: Impl.State = undefined;
            var recv_buf: [128]u8 = undefined;
            var recv_len: usize = 0;
            server.read(&loop, &c_read, &s_read, .{ .slice = &recv_buf }, usize, &recv_len, (struct {
                fn callback(
                    ud: ?*usize,
                    _: *xev.Loop,
                    _: *xev.Completion,
                    _: *Impl.State,
                    _: std.Io.net.IpAddress,
                    _: Impl,
                    _: xev.ReadBuffer,
                    r: xev.ReadError!usize,
                ) xev.CallbackAction {
                    ud.?.* = r catch unreachable;
                    return .disarm;
                }
            }).callback);

            // Send
            var send_buf = [_]u8{ 1, 1, 2, 3, 5, 8, 13 };
            var c_write: xev.Completion = undefined;
            var s_write: Impl.State = undefined;
            client.write(&loop, &c_write, &s_write, address, .{ .slice = &send_buf }, void, null, (struct {
                fn callback(
                    _: ?*void,
                    _: *xev.Loop,
                    _: *xev.Completion,
                    _: *Impl.State,
                    _: Impl,
                    _: xev.WriteBuffer,
                    r: xev.WriteError!usize,
                ) xev.CallbackAction {
                    _ = r catch unreachable;
                    return .disarm;
                }
            }).callback);

            // Wait for the send/receive
            try loop.run(.until_done);
            try testing.expect(recv_len > 0);
            try testing.expectEqualSlices(u8, &send_buf, recv_buf[0..recv_len]);

            // Close
            server.close(&loop, &c_read, void, null, (struct {
                fn callback(
                    _: ?*void,
                    _: *xev.Loop,
                    _: *xev.Completion,
                    _: Impl,
                    r: xev.CloseError!void,
                ) xev.CallbackAction {
                    _ = r catch unreachable;
                    return .disarm;
                }
            }).callback);
            client.close(&loop, &c_write, void, null, (struct {
                fn callback(
                    _: ?*void,
                    _: *xev.Loop,
                    _: *xev.Completion,
                    _: Impl,
                    r: xev.CloseError!void,
                ) xev.CallbackAction {
                    _ = r catch unreachable;
                    return .disarm;
                }
            }).callback);

            try loop.run(.until_done);
        }
    };
}
