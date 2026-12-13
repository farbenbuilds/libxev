const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
const linux = std.os.linux;
const posix = std.posix;
const common = @import("common.zig");
const xev_posix = @import("../posix.zig");

/// Process management, such as waiting for process exit.
pub fn Process(comptime xev: type) type {
    if (xev.dynamic) return ProcessDynamic(xev);

    return switch (xev.backend) {
        // Supported, uses pidfd
        .io_uring,
        .epoll,
        => ProcessPidFd(xev),

        .kqueue => ProcessKqueue(xev),

        .iocp => ProcessIocp(xev),

        // Unsupported
        .wasi_poll => struct {},
    };
}

/// Process implementation using pidfd (Linux).
fn ProcessPidFd(comptime xev: type) type {
    return struct {
        const Self = @This();

        /// The error that can come in the wait callback.
        pub const WaitError = xev.Sys.PollError || error{
            InvalidChild,
        };

        /// pidfd file descriptor
        fd: posix.fd_t,

        /// Create a new process watcher for the given pid.
        pub fn init(pid: posix.pid_t) !Self {
            // Note: SOCK_NONBLOCK == PIDFD_NONBLOCK but we should PR that
            // over to Zig.
            const res = linux.pidfd_open(pid, posix.SOCK.NONBLOCK);
            const fd = switch (posix.errno(res)) {
                .SUCCESS => @as(posix.fd_t, @intCast(res)),
                .INVAL => return error.InvalidArgument,
                .MFILE => return error.ProcessFdQuotaExceeded,
                .NFILE => return error.SystemFdQuotaExceeded,
                .NODEV => return error.SystemResources,
                .NOMEM => return error.SystemResources,
                else => |err| return posix.unexpectedErrno(err),
            };

            return .{
                .fd = fd,
            };
        }

        /// Clean up the process watcher.
        pub fn deinit(self: *Self) void {
            xev_posix.close(self.fd);
        }

        /// Wait for the process to exit. This will automatically call
        /// `waitpid` or equivalent and report the exit status.
        pub fn wait(
            self: Self,
            loop: *xev.Loop,
            c: *xev.Completion,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *xev.Loop,
                c: *xev.Completion,
                r: WaitError!u32,
            ) xev.CallbackAction,
        ) void {
            const events: u32 = comptime switch (xev.backend) {
                .io_uring => posix.POLL.IN,
                .epoll => linux.EPOLL.IN,
                else => unreachable,
            };

            c.* = .{
                .op = .{
                    .poll = .{
                        .fd = self.fd,
                        .events = events,
                    },
                },

                .userdata = userdata,
                .callback = (struct {
                    fn callback(
                        ud: ?*anyopaque,
                        l_inner: *xev.Loop,
                        c_inner: *xev.Completion,
                        r: xev.Result,
                    ) xev.CallbackAction {
                        const arg: WaitError!u32 = arg: {
                            // If our poll failed, report that error.
                            _ = r.poll catch |err| break :arg err;

                            // We need to wait on the pidfd because it is noted as ready
                            const fd = c_inner.op.poll.fd;
                            var info: linux.siginfo_t = undefined;
                            const res = linux.waitid(.PIDFD, fd, &info, linux.W.EXITED, null);

                            break :arg switch (posix.errno(res)) {
                                .SUCCESS => @as(u32, @intCast(info.fields.common.second.sigchld.status)),
                                .CHILD => error.InvalidChild,

                                // The fd isn't ready to read, I guess?
                                .AGAIN => return .rearm,
                                else => |err| err: {
                                    std.log.warn("unexpected process wait errno={}", .{err});
                                    break :err error.Unexpected;
                                },
                            };
                        };

                        return @call(.always_inline, cb, .{
                            common.userdataValue(Userdata, ud),
                            l_inner,
                            c_inner,
                            arg,
                        });
                    }
                }).callback,
            };
            loop.add(c);
        }

        test {
            _ = ProcessTests(
                xev,
                Self,
            );
        }
    };
}

fn reapProcess(pid: posix.pid_t) void {
    var status: c_int = undefined;
    while (true) switch (posix.errno(posix.system.waitpid(pid, &status, 0))) {
        .SUCCESS => return,
        .INTR => continue,
        .CHILD => return,
        else => unreachable,
    };
}

fn ProcessKqueue(comptime xev: type) type {
    return struct {
        const Self = @This();

        /// The error that can come in the wait callback.
        pub const WaitError = xev.Sys.ProcError;

        /// The pid to watch.
        pid: posix.pid_t,

        /// Create a new process watcher for the given pid.
        pub fn init(pid: posix.pid_t) !Self {
            return .{
                .pid = pid,
            };
        }

        /// Does nothing for Kqueue.
        pub fn deinit(self: *Self) void {
            _ = self;
        }

        fn wait_result(pid: posix.pid_t, result: WaitError!u32) WaitError!u32 {
            if (result) |code| {
                reapProcess(pid);
                return code;
            } else |err| {
                if (err != error.NoSuchProcess or pid <= 0) return err;
            }

            // A child can exit before EVFILT_PROC registration. Only consume
            // a terminal status for this child, without blocking the loop.
            var status: c_int = undefined;
            while (true) {
                const waited = posix.system.waitpid(pid, &status, posix.W.NOHANG);
                switch (posix.errno(waited)) {
                    .SUCCESS => {
                        if (waited != pid) return error.NoSuchProcess;
                        break;
                    },
                    .INTR => continue,
                    .CHILD => return error.NoSuchProcess,
                    else => |err| return posix.unexpectedErrno(err),
                }
            }
            const bits: u32 = @bitCast(status);
            if (posix.W.IFEXITED(bits)) return posix.W.EXITSTATUS(bits);
            if (posix.W.IFSIGNALED(bits)) return 0;
            return error.NoSuchProcess;
        }

        /// Wait for exit and reap the child. Keep this watcher the sole
        /// reaper until the callback, since a reaped PID can be reused.
        pub fn wait(
            self: Self,
            loop: *xev.Loop,
            c: *xev.Completion,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *xev.Loop,
                c: *xev.Completion,
                r: WaitError!u32,
            ) xev.CallbackAction,
        ) void {
            c.* = .{
                .op = .{
                    .proc = .{
                        .pid = self.pid,
                        .flags = xev.Sys.NOTE_EXIT_FLAGS,
                    },
                },

                .userdata = userdata,
                .callback = (struct {
                    fn callback(
                        ud: ?*anyopaque,
                        l_inner: *xev.Loop,
                        c_inner: *xev.Completion,
                        r: xev.Result,
                    ) xev.CallbackAction {
                        return @call(.always_inline, cb, .{
                            common.userdataValue(Userdata, ud),
                            l_inner,
                            c_inner,
                            wait_result(c_inner.op.proc.pid, r.proc),
                        });
                    }
                }).callback,
            };
            loop.add(c);
        }

        const WaitProbe = struct {
            calls: usize = 0,
            result: WaitError!u32 = undefined,

            fn record(ud: ?*WaitProbe, _: *xev.Loop, _: *xev.Completion, result: WaitError!u32) xev.CallbackAction {
                const probe = ud.?;
                probe.calls += 1;
                probe.result = result;
                return .disarm;
            }

            fn inject(pid: posix.pid_t, failure: WaitError) !WaitProbe {
                const testing = std.testing;
                var loop = try xev.Loop.init(.{});
                defer loop.deinit();
                var watcher = try Self.init(pid);
                defer watcher.deinit();
                var probe: WaitProbe = .{};
                var c: xev.Completion = .{};
                watcher.wait(&loop, &c, WaitProbe, &probe, record);

                // Reproduce the EV_ERROR queue state even on kernels that
                // register an EVFILT_PROC watch on a zombie successfully.
                try testing.expectEqual(&c, loop.submissions.pop().?);
                c.flags.state = .dead;
                c.result = .{ .proc = failure };
                loop.completions.push(&c);
                try loop.run(.no_wait);
                try testing.expectEqual(1, probe.calls);
                try testing.expectEqual(.dead, c.state());
                try testing.expectEqual(0, loop.active);
                try testing.expect(loop.submissions.empty() and loop.completions.empty());
                return probe;
            }

            // sys/wait.h defines different id_t, P_PID and waitid options.
            const Id = if (builtin.os.tag == .freebsd) i64 else u32;
            extern "c" fn waitid(kind: c_int, id: Id, info: *posix.siginfo_t, options: c_int) c_int;

            fn observe_exit(pid: posix.pid_t) !void {
                const p_pid = if (builtin.os.tag == .freebsd) 0 else 1;
                const exited_nowait = if (builtin.os.tag == .freebsd) posix.W.EXITED | posix.W.NOWAIT else 0x04 | 0x20;
                for (0..2000) |_| {
                    var info: posix.siginfo_t = undefined;
                    info.pid = 0;
                    const rc = waitid(p_pid, @intCast(pid), &info, exited_nowait | posix.W.NOHANG);
                    switch (posix.errno(rc)) {
                        .SUCCESS => if (info.pid == pid) return,
                        .INTR => continue,
                        else => |err| return posix.unexpectedErrno(err),
                    }
                    try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
                }
                return error.Timeout;
            }

            fn exited(command: []const u8, code: u32) !void {
                const testing = std.testing;
                const child = try std.process.spawn(testing.io, .{ .argv = &.{ "sh", "-c", command } });
                const pid = child.id.?;
                errdefer reapProcess(pid);
                try observe_exit(pid);
                const probe = try inject(pid, error.NoSuchProcess);
                try testing.expectEqual(code, try probe.result);
                var status: c_int = undefined;
                try testing.expectEqual(posix.E.CHILD, posix.errno(posix.system.waitpid(pid, &status, posix.W.NOHANG)));
            }
        };

        test "process wait registration race exits 0" {
            try WaitProbe.exited("exit 0", 0);
        }

        test "process wait registration race exits 42" {
            try WaitProbe.exited("exit 42", 42);
        }

        test "process wait registration race preserves signaled exit convention" {
            try WaitProbe.exited("kill -KILL $$", 0);
        }

        test "process wait registration miss leaves a live child alone" {
            var child = try std.process.spawn(std.testing.io, .{ .argv = &.{ "sh", "-c", "read line" }, .stdin = .pipe });
            defer child.kill(std.testing.io);
            const pid = child.id.?;
            const probe = try WaitProbe.inject(pid, error.NoSuchProcess);
            try std.testing.expectError(error.NoSuchProcess, probe.result);
            var status: c_int = undefined;
            try std.testing.expectEqual(0, posix.system.waitpid(pid, &status, posix.W.NOHANG));
        }

        test "process wait registration miss after reaping" {
            var child = try std.process.spawn(std.testing.io, .{ .argv = &.{ "sh", "-c", "exit 42" } });
            const pid = child.id.?;
            _ = try child.wait(std.testing.io);
            const probe = try WaitProbe.inject(pid, error.NoSuchProcess);
            try std.testing.expectError(error.NoSuchProcess, probe.result);
        }

        test "process wait ignores unrelated PIDs and preserves other errors" {
            const child = try std.process.spawn(std.testing.io, .{ .argv = &.{ "sh", "-c", "exit 42" } });
            const pid = child.id.?;
            defer reapProcess(pid);
            try WaitProbe.observe_exit(pid);
            for ([_]posix.pid_t{ 0, -1 }) |invalid| {
                const probe = try WaitProbe.inject(invalid, error.NoSuchProcess);
                try std.testing.expectError(error.NoSuchProcess, probe.result);
            }
            for ([_]WaitError{ error.Canceled, error.MissingKevent, error.Unexpected }) |failure| {
                const probe = try WaitProbe.inject(pid, failure);
                try std.testing.expectError(failure, probe.result);
            }
            try WaitProbe.observe_exit(pid);
        }

        test {
            _ = ProcessTests(
                xev,
                Self,
            );
        }
    };
}

const windows = @import("../windows.zig");
fn ProcessIocp(comptime xev: type) type {
    return struct {
        const Self = @This();

        pub const WaitError = xev.Sys.JobObjectError;

        job: windows.HANDLE,
        process: windows.HANDLE,

        pub fn init(process: posix.pid_t) !Self {
            const current_process = windows.kernel32.GetCurrentProcess();

            // Duplicate the process handle so we don't rely on the caller keeping it alive
            var dup_process: windows.HANDLE = undefined;
            const dup_result = windows.kernel32.DuplicateHandle(
                current_process,
                process,
                current_process,
                &dup_process,
                0,
                windows.FALSE,
                windows.DUPLICATE_SAME_ACCESS,
            );
            if (dup_result == .FALSE) return windows.unexpectedError(windows.kernel32.GetLastError());

            const job = try windows.exp.CreateJobObject(null, null);
            errdefer _ = windows.CloseHandle(job);

            try windows.exp.AssignProcessToJobObject(job, dup_process);

            return .{
                .job = job,
                .process = dup_process,
            };
        }

        pub fn deinit(self: *Self) void {
            _ = windows.CloseHandle(self.job);
            _ = windows.CloseHandle(self.process);
        }

        pub fn wait(
            self: Self,
            loop: *xev.Loop,
            c: *xev.Completion,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *xev.Loop,
                c: *xev.Completion,
                r: WaitError!u32,
            ) xev.CallbackAction,
        ) void {
            c.* = .{
                .op = .{
                    .job_object = .{
                        .job = self.job,
                        .userdata = self.process,
                    },
                },
                .userdata = userdata,
                .callback = (struct {
                    fn callback(
                        ud: ?*anyopaque,
                        l_inner: *xev.Loop,
                        c_inner: *xev.Completion,
                        r: xev.Result,
                    ) xev.CallbackAction {
                        if (r.job_object) |result| {
                            switch (result) {
                                .associated => {
                                    // There was a period of time between when the job object was created
                                    // and when it was associated with the completion port. We may have
                                    // missed a notification, so check if it's still alive.

                                    var exit_code: windows.DWORD = undefined;
                                    const process: windows.HANDLE = @ptrCast(c_inner.op.job_object.userdata);
                                    const has_code = windows.kernel32.GetExitCodeProcess(process, &exit_code) != .FALSE;
                                    if (!has_code) std.log.warn("unable to get exit code for process={}", .{windows.kernel32.GetLastError()});
                                    if (exit_code == windows.exp.STILL_ACTIVE) return .rearm;

                                    return @call(.always_inline, cb, .{
                                        common.userdataValue(Userdata, ud),
                                        l_inner,
                                        c_inner,
                                        exit_code,
                                    });
                                },
                                .message => |message| {
                                    const result_inner = switch (message.type) {
                                        .JOB_OBJECT_MSG_EXIT_PROCESS,
                                        .JOB_OBJECT_MSG_ABNORMAL_EXIT_PROCESS,
                                        => b: {
                                            const process: windows.HANDLE = @ptrCast(c_inner.op.job_object.userdata);
                                            const pid = windows.exp.k32.GetProcessId(process);
                                            if (pid == 0) break :b WaitError.Unexpected;
                                            if (message.value != pid) return .rearm;

                                            var exit_code: windows.DWORD = undefined;
                                            const has_code = windows.kernel32.GetExitCodeProcess(process, &exit_code) != .FALSE;
                                            if (!has_code) std.log.warn("unable to get exit code for process={}", .{windows.kernel32.GetLastError()});
                                            break :b if (has_code) exit_code else WaitError.Unexpected;
                                        },
                                        else => return .rearm,
                                    };

                                    return @call(.always_inline, cb, .{ common.userdataValue(Userdata, ud), l_inner, c_inner, result_inner });
                                },
                            }
                        } else |err| {
                            return @call(.always_inline, cb, .{
                                common.userdataValue(Userdata, ud),
                                l_inner,
                                c_inner,
                                err,
                            });
                        }
                    }
                }).callback,
            };
            loop.add(c);
        }

        test {
            _ = ProcessTests(
                xev,
                Self,
            );
        }
    };
}

fn ProcessDynamic(comptime dynamic: type) type {
    return struct {
        const Self = @This();

        backend: Union,

        pub const Union = dynamic.Union(&.{"Process"});
        pub const WaitError = dynamic.ErrorSet(&.{ "Process", "WaitError" });

        pub fn init(fd: posix.pid_t) !Self {
            return .{ .backend = switch (dynamic.backend) {
                inline else => |tag| backend: {
                    const api = (comptime dynamic.superset(tag)).Api();
                    break :backend @unionInit(
                        Union,
                        @tagName(tag),
                        try api.Process.init(fd),
                    );
                },
            } };
        }

        pub fn deinit(self: *Self) void {
            switch (dynamic.backend) {
                inline else => |tag| @field(
                    self.backend,
                    @tagName(tag),
                ).deinit(),
            }
        }

        pub fn wait(
            self: Self,
            loop: *dynamic.Loop,
            c: *dynamic.Completion,
            comptime Userdata: type,
            userdata: ?*Userdata,
            comptime cb: *const fn (
                ud: ?*Userdata,
                l: *dynamic.Loop,
                c: *dynamic.Completion,
                r: WaitError!u32,
            ) dynamic.CallbackAction,
        ) void {
            switch (dynamic.backend) {
                inline else => |tag| {
                    c.ensureTag(tag);

                    const api = (comptime dynamic.superset(tag)).Api();
                    const api_cb = (struct {
                        fn callback(
                            ud_inner: ?*Userdata,
                            l_inner: *api.Loop,
                            c_inner: *api.Completion,
                            r_inner: api.Process.WaitError!u32,
                        ) dynamic.CallbackAction {
                            return cb(
                                ud_inner,
                                @fieldParentPtr("backend", @as(
                                    *dynamic.Loop.Union,
                                    @fieldParentPtr(@tagName(tag), l_inner),
                                )),
                                @fieldParentPtr("value", @as(
                                    *dynamic.Completion.Union,
                                    @fieldParentPtr(@tagName(tag), c_inner),
                                )),
                                r_inner,
                            );
                        }
                    }).callback;

                    @field(
                        self.backend,
                        @tagName(tag),
                    ).wait(
                        &@field(loop.backend, @tagName(tag)),
                        &@field(c.value, @tagName(tag)),
                        Userdata,
                        userdata,
                        api_cb,
                    );
                },
            }
        }

        test {
            _ = ProcessTests(
                dynamic,
                Self,
            );
        }
    };
}

fn ProcessTests(
    comptime xev: type,
    comptime Impl: type,
) type {
    return struct {
        const argv_0: []const []const u8 = switch (builtin.os.tag) {
            .windows => &.{ "cmd.exe", "/C", "exit 0" },
            else => &.{ "sh", "-c", "exit 0" },
        };

        const argv_42: []const []const u8 = switch (builtin.os.tag) {
            .windows => &.{ "cmd.exe", "/C", "exit 42" },
            else => &.{ "sh", "-c", "exit 42" },
        };

        test "process wait" {
            const testing = std.testing;
            const io = testing.io;

            const child = try std.process.spawn(io, .{ .argv = argv_0 });

            var loop = try xev.Loop.init(.{});
            defer loop.deinit();

            var p = try Impl.init(child.id.?);
            defer p.deinit();

            // Wait
            var code: ?u32 = null;
            var c_wait: xev.Completion = .{};
            p.wait(&loop, &c_wait, ?u32, &code, (struct {
                fn callback(
                    ud: ?*?u32,
                    _: *xev.Loop,
                    _: *xev.Completion,
                    r: Impl.WaitError!u32,
                ) xev.CallbackAction {
                    ud.?.* = r catch unreachable;
                    return .disarm;
                }
            }).callback);

            // Wait for wake
            try loop.run(.until_done);
            try testing.expectEqual(@as(u32, 0), code.?);
        }

        test "process wait with non-zero exit code" {
            if (builtin.os.tag == .freebsd) return error.SkipZigTest;
            const testing = std.testing;
            const io = testing.io;

            const child = try std.process.spawn(io, .{ .argv = argv_42 });

            var loop = try xev.Loop.init(.{});
            defer loop.deinit();

            var p = try Impl.init(child.id.?);
            defer p.deinit();

            // Wait
            var code: ?u32 = null;
            var c_wait: xev.Completion = .{};
            p.wait(&loop, &c_wait, ?u32, &code, (struct {
                fn callback(
                    ud: ?*?u32,
                    _: *xev.Loop,
                    _: *xev.Completion,
                    r: Impl.WaitError!u32,
                ) xev.CallbackAction {
                    ud.?.* = r catch unreachable;
                    return .disarm;
                }
            }).callback);

            // Wait for wake
            try loop.run(.until_done);
            try testing.expectEqual(@as(u32, 42), code.?);
        }

        test "process wait on a process that already exited" {
            const testing = std.testing;
            const io = testing.io;

            var child = try std.process.spawn(io, .{ .argv = argv_0 });

            var loop = try xev.Loop.init(.{});
            defer loop.deinit();

            var p = try Impl.init(child.id.?);
            defer p.deinit();

            _ = try child.wait(io);

            // Wait
            var code: ?u32 = null;
            var c_wait: xev.Completion = .{};
            p.wait(&loop, &c_wait, ?u32, &code, (struct {
                fn callback(
                    ud: ?*?u32,
                    _: *xev.Loop,
                    _: *xev.Completion,
                    r: Impl.WaitError!u32,
                ) xev.CallbackAction {
                    ud.?.* = r catch 0;
                    return .disarm;
                }
            }).callback);

            // Wait for wake
            try loop.run(.until_done);
            try testing.expectEqual(@as(u32, 0), code.?);
        }
    };
}
