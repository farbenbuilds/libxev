//! Backend to use kqueue. This is currently only tested on macOS but
//! support for BSDs is planned (if it doesn't already work).
const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
const posix = std.posix;
const timer_deadline = @import("timer_deadline.zig");
const darwin = @import("../darwin.zig");
const xev_posix = @import("../posix.zig");
const net = xev_posix.net;
const queue = @import("../queue.zig");
const queue_mpsc = @import("../queue_mpsc.zig");
const heap = @import("../heap.zig");
const ThreadPool = @import("../ThreadPool.zig");
const Async = @import("../main.zig").Kqueue.Async;
const KEventError = std.Io.Kqueue.KEventError;

const looppkg = @import("../loop.zig");
const Options = looppkg.Options;
const RunMode = looppkg.RunMode;
const Callback = looppkg.Callback(@This());
const CallbackAction = looppkg.CallbackAction;
const CompletionState = looppkg.CompletionState;
const noopCallback = looppkg.NoopCallback(@This());

const log = std.log.scoped(.libxev_kqueue);

/// True if this backend is available on this platform.
pub fn available() bool {
    return switch (builtin.os.tag) {
        // macOS uses kqueue
        .ios, .macos, .visionos => true,

        // BSDs use kqueue, but we only test on FreeBSD for now.
        // kqueue isn't exactly the same here as it is on Apple platforms.
        .freebsd => true,

        // Technically other BSDs support kqueue but our implementation
        // below hard requires mach ports currently. That's not a fundamental
        // requirement but until someone makes this implementation work
        // on other BSDs we'll just say it isn't available.
        else => false,
    };
}

pub const NOTE_EXIT_FLAGS = switch (builtin.os.tag) {
    .ios, .macos, .visionos => std.c.NOTE.EXIT | std.c.NOTE.EXITSTATUS,
    .freebsd => std.c.NOTE.EXIT,
    else => @compileError("kqueue not supported yet for target OS"),
};

pub const Loop = struct {
    const TimerHeap = heap.Intrusive(Timer, void, Timer.less);
    const TaskCompletionQueue = queue_mpsc.Intrusive(Completion);

    /// The fd of the kqueue.
    kqueue_fd: posix.fd_t,

    /// The wakeup mechanism (mach ports on Apple, eventfd on BSD).
    wakeup_state: Wakeup,

    /// The number of active completions. This DOES NOT include completions that
    /// are queued in the submissions queue.
    active: usize = 0,

    /// Our queue of submissions that we want to enqueue on the next tick.
    /// These are NOT started, they are NOT submitted to kqueue. They are
    /// pending.
    submissions: queue.Intrusive(Completion) = .{},

    /// The queue of cancellation requests. These will point to the
    /// completion that we need to cancel. We don't queue the exact completion
    /// to cancel because it may be in another queue.
    cancellations: queue.Intrusive(Completion) = .{},

    /// Our queue of completed completions where the callback hasn't been
    /// called yet, but the "result" field should be set on every completion.
    /// This is used to delay completion callbacks until the next tick.
    /// A completion reported by `submit()` can still be registered in kqueue;
    /// the queue defers its callback until the next tick.
    completions: queue.Intrusive(Completion) = .{},

    /// Heap of timers. We use heaps instead of the EVFILT_TIMER because
    /// it avoids a lot of syscalls in the case where there are a LOT of
    /// timers.
    timers: TimerHeap = .{ .context = {} },

    /// The thread pool to use for blocking operations that kqueue can't do.
    thread_pool: ?*ThreadPool,

    /// The MPSC queue for completed completions from the thread pool.
    thread_pool_completions: TaskCompletionQueue,

    /// Cached time
    cached_now: posix.timespec,

    /// Some internal fields we can pack for better space.
    flags: packed struct {
        /// True once it is initialized.
        init: bool = false,

        /// Whether we're in a run or not (to prevent nested runs).
        in_run: bool = false,

        /// Whether our loop is in a stopped state or not.
        stopped: bool = false,
    } = .{},

    /// Initialize a new kqueue-backed event loop. See the Options docs
    /// for what options matter for kqueue.
    pub fn init(options: Options) !Loop {
        // This creates a new kqueue fd
        const fd = try createKqueueFd();
        errdefer xev_posix.close(fd);

        const wakeup_state: Wakeup = try .init();
        errdefer wakeup_state.deinit();

        var res: Loop = .{
            .kqueue_fd = fd,
            .wakeup_state = wakeup_state,
            .thread_pool = options.thread_pool,
            .thread_pool_completions = undefined,
            .cached_now = undefined,
        };

        res.update_now();
        return res;
    }

    /// Deinitialize the loop, this closes the kqueue. Any events that
    /// were unprocessed are lost -- their callbacks will never be called.
    pub fn deinit(self: *Loop) void {
        xev_posix.close(self.kqueue_fd);
        self.wakeup_state.deinit();
    }

    /// Stop the loop. This can only be called from the main thread.
    /// This will stop the loop forever. Future ticks will do nothing.
    ///
    /// This does NOT stop any completions that are queued to be executed
    /// in the thread pool. If you are using a thread pool, completions
    /// are not safe to recover until the thread pool is shut down. If
    /// you're not using a thread pool, all completions are safe to
    /// read/write once any outstanding `run` or `tick` calls are returned.
    pub fn stop(self: *Loop) void {
        self.flags.stopped = true;
    }

    /// Returns true if the loop is stopped. This may mean there
    /// are still pending completions to be processed.
    pub fn stopped(self: *Loop) bool {
        return self.flags.stopped;
    }

    /// Add a completion to the loop. The completion is not started until
    /// the loop is run (`run`, `tick`) or an explicit submission request
    /// is made (`submit`).
    pub fn add(self: *Loop, completion: *Completion) void {
        // If this is a cancellation, we special case it and add it to
        // a separate queue so we can handle them first.
        if (completion.op == .cancel) {
            assert(!self.start(completion, undefined));
            return;
        }

        // We just add the completion to the queue. Failures can happen
        // at submission or tick time.
        completion.flags.state = .adding;
        self.submissions.push(completion);
    }

    /// Submit any enqueue completions. This does not fire any callbacks
    /// for completed events (success or error). Callbacks are only fired
    /// on the next tick.
    ///
    /// If an error is returned, some events might be lost. Errors are
    /// exceptional and should generally not happen. If we could recover
    /// which completions were not submitted and restore them we would,
    /// but the kqueue API doesn't provide that level of clarity.
    pub fn submit(self: *Loop) !void {
        // We try to submit as many events at once as we can.
        var events: [256]Kevent = undefined;
        var events_len: usize = 0;

        // Submit all the submissions. We copy the submission queue so that
        // any resubmits don't cause an infinite loop.
        var queued = self.submissions;
        self.submissions = .{};

        // On error, we have to restore the queue because we may be batching.
        errdefer self.submissions = queued;

        while (true) {
            queue_pop: while (queued.pop()) |c| {
                switch (c.flags.state) {
                    // If we're adding then we start the event.
                    .adding => if (self.start(c, &events[events_len])) {
                        events_len += 1;
                        if (events_len >= events.len) break :queue_pop;
                    },

                    // If we're deleting then we create a deletion event and
                    // queue the completion to notify cancellation.
                    .deleting => if (c.kevent()) |ev| {
                        const ecanceled = errno_to_result(.CANCELED);
                        c.result = c.syscall_result(ecanceled);
                        c.flags.canceled = true;
                        c.flags.state = .dead;
                        self.completions.push(c);

                        events[events_len] = ev;
                        events[events_len].flags = std.c.EV.DELETE;
                        events_len += 1;
                        if (events_len >= events.len) break :queue_pop;
                    },

                    // This is set if the completion was canceled while in the
                    // submission queue. This is a special case where we still
                    // want to call the callback to tell it it was canceled.
                    .dead => self.stop_completion(c),

                    // Shouldn't happen if our logic is all correct.
                    .active => log.err(
                        "invalid state in submission queue state={}",
                        .{c.flags.state},
                    ),
                }
            }

            // If we have no events then we have to have gone through the entire
            // submission queue and we're done.
            if (events_len == 0) break;

            // Zero timeout so that kevent returns immediately.
            var timeout = std.mem.zeroes(posix.timespec);
            const completed = try kevent_syscall(
                self.kqueue_fd,
                events[0..events_len],
                events[0..events.len],
                &timeout,
            );
            events_len = 0;

            // Go through the completed events and queue them.
            // NOTE: we currently never process completions (we set
            // event list to zero length) because it was leading to
            // memory corruption we need to investigate.
            for (events[0..completed]) |ev| {
                // Zero udata values are internal events that we do nothing
                // on such as the mach port wakeup.
                if (ev.udata == 0) continue;

                // We handle deletions separately.
                if (ev.flags & std.c.EV.DELETE != 0) continue;

                const c: *Completion = @ptrFromInt(@as(usize, @intCast(ev.udata)));

                // A level-triggered filter is reported again by every kevent
                // call until its callback drains it. Skip a completion that is
                // already queued or is currently being dispatched, and do it
                // before perform() so a second read or accept cannot consume
                // work and then discard the result.
                if (c.flags.state != .active or
                    c.flags.threadpool or
                    c.next != null or
                    self.completions.tail == c) continue;

                // If EV_ERROR is set, then submission failed for this
                // completion. We get the syscall errorcode from data and
                // store it.
                if (ev.flags & std.c.EV.ERROR != 0) {
                    c.result = c.syscall_result(-@as(i32, @intCast(ev.data)));
                    // The filter was never registered; balance the active
                    // count taken by start().
                    std.debug.assert(self.active > 0);
                    self.active -= 1;
                    c.flags.state = .dead;
                } else {
                    // No error, means that this completion is ready to work.
                    c.result = c.perform(&ev);
                }

                assert(c.result != null);
                self.completions.push(c);
            }
        }
    }

    fn too_late(target: *const Completion) bool {
        // A scheduled worker can write result concurrently.
        if (target.flags.state == .active and
            (target.flags.threadpool or target.op == .cancel)) return true;
        return target.result != null;
    }

    /// Process the cancellations queue. This doesn't call any callbacks
    /// or perform any syscalls. This just shuffles state around and sets
    /// things up for cancellation to occur.
    fn process_cancellations(self: *Loop) void {
        while (self.cancellations.pop()) |c| {
            // A queued target may have dispatched since add(). Only revisit
            // undecided requests, including ones followed by explicit submit().
            if (c.result != null) {
                self.completions.push(c);
                continue;
            }
            const target = c.op.cancel.c;
            // All requests in this batch observe the same dispatch, even
            // if the callback rearmed and cleared its queued result.
            target.flags.cancel_pending = false;
            if (target.flags.dispatched or too_late(target)) {
                c.result = .{ .cancel = error.TooLate };
                self.completions.push(c);
                continue;
            }

            switch (target.flags.state) {
                // If the target is dead already we do nothing.
                .dead => {},

                // If the targeting is in the process of being removed
                // from the kqueue we do nothing because its already done.
                .deleting => {},

                // If they are in the submission queue, mark them as dead
                // so they will never be submitted.
                .adding => target.flags.state = .dead,

                // If it is active we need to schedule the deletion.
                .active => self.stop_completion(target),
            }

            // We completed the cancellation.
            c.result = .{ .cancel = {} };
            self.completions.push(c);
        }
    }

    /// Run the event loop. See RunMode documentation for details on modes.
    /// Once the loop is run, the pointer MUST remain stable.
    pub fn run(self: *Loop, mode: RunMode) !void {
        switch (mode) {
            .no_wait => try self.tick(0),
            .once => try self.tick(1),
            .until_done => while (!self.done()) try self.tick(1),
        }
    }

    /// Tick through the event loop once, waiting for at least "wait" completions
    /// to be processed by the loop itself.
    pub fn tick(self: *Loop, wait: u32) !void {
        // If we're stopped then the loop is fully over.
        if (self.flags.stopped) return;

        // We can't nest runs.
        if (self.flags.in_run) return error.NestedRunsNotAllowed;
        self.flags.in_run = true;
        defer self.flags.in_run = false;

        // Initialize
        if (!self.flags.init) {
            self.flags.init = true;

            if (self.thread_pool != null) {
                self.thread_pool_completions.init();
            }

            self.wakeup_state.setup(self.kqueue_fd) catch |err| {
                // We reset initialization because we can't do anything
                // safely unless we get this mach port registered!
                self.flags.init = false;
                return err;
            };
        }

        // The list of events, used as both a changelist and eventlist.
        var events: [256]Kevent = undefined;

        // The number of events in the events array to submit as changes
        // on repeat ticks. Used mostly for efficient disarm.
        var changes: usize = 0;

        var wait_rem = @as(usize, @intCast(wait));

        // Handle all of our cancellations first because we may be able
        // to stop submissions from even happening if its still queued.
        // Plus, cancellations sometimes add more to the submission queue
        // (to remove from kqueue)
        self.process_cancellations();

        // TODO(mitchellh): an optimization in the future is for the last
        // batch of submissions to return the changelist, because we can
        // reuse that for the kevent call later...
        try self.submit();

        // Explaining the loop condition: we want to loop only if we have
        // active handles (because it means we have something to do)
        // and we have stuff we want to wait for still (wait_rem > 0) or
        // we requested just a nowait tick (because we have to loop at least
        // once).
        //
        // We also loop if there are any requested changes. Requested
        // changes are only ever deletions currently, so we just process
        // those until we have no more.
        while (true) {
            // If we're stopped then the loop is fully over.
            if (self.flags.stopped) return;

            // We must update our time no matter what
            self.update_now();

            // NOTE(mitchellh): This is a hideous boolean statement we should
            // clean it up.
            if (!((self.active > 0 and (wait == 0 or wait_rem > 0)) or
                changes > 0 or
                !self.completions.empty())) break;

            // Run our expired timers
            const now_timer: Timer = .{ .next = self.cached_now };
            while (self.timers.peek()) |t| {
                if (!Timer.less({}, t, &now_timer)) break;

                // Remove the timer
                assert(self.timers.deleteMin().? == t);

                // Mark completion as done
                const c = t.c;
                Completion.begin_callback(c);

                // We mark it as inactive here because if we rearm below
                // the start() function will reincrement this.
                self.active -= 1;

                // Lower our remaining count since we have processed something.
                wait_rem -|= 1;

                // Invoke
                const action = c.callback(c.userdata, self, c, .{ .timer = .expiration });
                switch (action) {
                    .disarm => {},

                    // We use undefined as the second param because timers
                    // never set a kevent, and we assert false for the same
                    // reason.
                    .rearm => assert(!self.start(c, undefined)),
                }
            }

            // Migrate our completions from the thread pool MPSC queue to our
            // completion queue.
            // TODO: unify the queues
            if (self.thread_pool != null) {
                while (self.thread_pool_completions.pop()) |c| {
                    self.completions.push(c);
                }
            }

            // Process the completions we already have completed.
            while (self.completions.pop()) |c| {
                // disarm_ev is the Kevent to use for disarming if the
                // completion wants to disarm. We have to calculate this up
                // front because c can be reused in callback.
                const disarm_ev: ?Kevent = ev: {
                    // If we're not active then we were never part of the kqueue.
                    // If we are part of a threadpool we also never were part
                    // of the kqueue.
                    if (c.flags.state != .active or
                        c.flags.threadpool) break :ev null;

                    break :ev c.kevent();
                };

                // We store whether this completion was active so we can decrement
                // the active count later
                const c_active = c.flags.state == .active;
                Completion.begin_callback(c);

                // Decrease our waiters because we are definitely processing one.
                wait_rem -|= 1;

                // The callback may recycle the completion. Consume the queued
                // result and snapshot cancellation before transferring ownership.
                const result = c.result.?;
                const canceled = c.flags.canceled;
                c.result = null;
                c.flags.canceled = false;
                const action = c.callback(c.userdata, self, c, result);
                switch (if (canceled) CallbackAction.disarm else action) {
                    // If we're active we have to schedule a delete. Otherwise
                    // we do nothing because we were never part of the kqueue.
                    .disarm => {
                        if (disarm_ev) |ev| {
                            events[changes] = ev;
                            events[changes].flags = std.c.EV.DELETE;
                            events[changes].udata = 0;
                            changes += 1;
                            assert(changes <= events.len);
                        }

                        if (c_active) self.active -= 1;
                    },

                    // Still registered with kqueue (reported by submit's event
                    // list): it must stay active, or its next event queues it
                    // twice. Completions that were never registered are
                    // resubmitted in `.adding` state so submit() calls start().
                    .rearm => if (disarm_ev != null) {
                        c.flags.state = .active;
                        c.result = null;
                    } else {
                        if (c_active) self.active -= 1;
                        c.flags.state = .adding;
                        c.result = null;
                        self.submissions.push(c);
                    },
                }

                // If we filled the events slice, we break to avoid overflow.
                if (changes == events.len) break;
            }

            // Determine our next timeout based on the timers
            const timeout: ?posix.timespec = timeout: {
                if (wait_rem == 0) break :timeout std.mem.zeroes(posix.timespec);

                // If we have a timer, we want to set the timeout to our next
                // timer value. If we have no timer, we wait forever.
                const t = self.timers.peek() orelse break :timeout null;

                // Determine the time in milliseconds.
                const ms_now = @as(u64, @intCast(self.cached_now.sec)) * std.time.ms_per_s +
                    @as(u64, @intCast(self.cached_now.nsec)) / std.time.ns_per_ms;
                const ms_next = @as(u64, @intCast(t.next.sec)) * std.time.ms_per_s +
                    @as(u64, @intCast(t.next.nsec)) / std.time.ns_per_ms;
                const ms = ms_next -| ms_now;

                // Convert to s/ns for the timespec
                const sec = ms / std.time.ms_per_s;
                const nsec = (ms % std.time.ms_per_s) * std.time.ns_per_ms;
                break :timeout .{ .sec = @intCast(sec), .nsec = @intCast(nsec) };
            };

            // Wait for changes. Note that we ALWAYS attempt to get completions
            // back even if are done waiting (wait_rem == 0) because if we have
            // to make a syscall to submit changes, we might as well also check
            // for done events too.
            const completed = completed: while (true) {
                break :completed kevent_syscall(
                    self.kqueue_fd,
                    events[0..changes],
                    events[0..events.len],
                    if (timeout) |*t| t else null,
                ) catch |err| switch (err) {
                    // This should never happen because we always have
                    // space in our event list. If I'm reading the BSD source
                    // right (and Apple does something similar...) then ENOENT
                    // is always put into the eventlist if there is space:
                    // https://github.com/freebsd/freebsd-src/blob/5a4a83fd0e67a0d7787d2f3e09ef0e5552a1ffb6/sys/kern/kern_event.c#L1668
                    error.EventNotFound => unreachable,

                    // Any other error is fatal
                    else => return err,
                };
            };

            // Reset changes since they're not submitted
            changes = 0;

            // Go through the completed events and queue them.
            for (events[0..completed]) |ev| {
                // Zero udata values are internal events that we do nothing
                // on such as the mach port wakeup.
                if (ev.udata == 0) continue;

                // Ignore any successful deletions. This can only happen
                // from disarms below and in that case we already processed
                // their callback.
                if (ev.flags & std.c.EV.DELETE != 0) continue;

                // This can only be set during changelist processing so
                // that means that this event was never actually active.
                // Therefore, we only decrement the waiters by 1 if we
                // processed an active change.
                if (ev.flags & std.c.EV.ERROR != 0) {
                    // We cannot use c here because c is already dead
                    // at this point for this event.
                    continue;
                }

                const c: *Completion = @ptrFromInt(@as(usize, @intCast(ev.udata)));

                // A nested submit() can requeue a ready completion from this
                // outer event batch. Skip it here; its queued copy will run
                // the callback and account for wait_rem.
                if (c.flags.state != .active or
                    c.flags.threadpool or
                    c.next != null or
                    self.completions.tail == c) continue;
                wait_rem -|= 1;

                // c is ready to be reused right away if we're disarming
                // so we mark it as dead.
                Completion.begin_callback(c);

                const result = c.perform(&ev);
                const action = c.callback(c.userdata, self, c, result);
                switch (action) {
                    .disarm => {
                        // Mark this event for deletion, it'll happen
                        // on the next tick.
                        events[changes] = ev;
                        events[changes].flags = std.c.EV.DELETE;
                        events[changes].udata = 0;
                        changes += 1;
                        assert(changes <= events.len);

                        self.active -= 1;
                    },

                    // We rearm by default with kqueue so we just have to make
                    // sure that the state is correct.
                    .rearm => {
                        c.flags.state = .active;
                    },
                }
            }

            // If we ran through the loop once we break if we don't care.
            // Pending deletes still need one submission before returning.
            if (wait == 0 and changes == 0) break;
        }
    }

    /// Returns the "loop" time in milliseconds. The loop time is updated
    /// once per loop tick, before IO polling occurs. It remains constant
    /// throughout callback execution.
    ///
    /// You can force an update of the "now" value by calling update_now()
    /// at any time from the main thread.
    ///
    /// The clock that is used is not guaranteed. In general, a monotonic
    /// clock source is always used if available. This value should typically
    /// just be used for relative time calculations within the loop, such as
    /// answering the question "did this happen <x> ms ago?".
    pub fn now(self: *Loop) i64 {
        // If anything overflows we just return the max value.
        const max = std.math.maxInt(i64);

        // Calculate all the values, being careful about overflows in order
        // to just return the maximum value.
        const sec = std.math.mul(isize, self.cached_now.sec, std.time.ms_per_s) catch return max;
        const nsec = @divFloor(self.cached_now.nsec, std.time.ns_per_ms);
        return std.math.lossyCast(i64, sec +| nsec);
    }

    /// Update the cached time.
    pub fn update_now(self: *Loop) void {
        switch (posix.errno(posix.system.clock_gettime(posix.CLOCK.MONOTONIC, &self.cached_now))) {
            .SUCCESS => {},
            else => {},
        }
    }

    /// Add a timer to the loop. The timer will execute in "next_ms". This
    /// is oneshot: the timer will not repeat. To repeat a timer, either
    /// schedule another in your callback or return rearm from the callback.
    pub fn timer(
        self: *Loop,
        c: *Completion,
        next_ms: u64,
        userdata: ?*anyopaque,
        comptime cb: Callback,
    ) void {
        c.* = .{
            .op = .{
                .timer = .{
                    .next = self.timer_next(next_ms),
                },
            },
            .userdata = userdata,
            .callback = cb,
        };

        self.add(c);
    }

    /// See io_uring.timer_reset for docs.
    pub fn timer_reset(
        self: *Loop,
        c: *Completion,
        c_cancel: *Completion,
        next_ms: u64,
        userdata: ?*anyopaque,
        comptime cb: Callback,
    ) void {
        switch (c.flags.state) {
            .dead, .deleting => {
                self.timer(c, next_ms, userdata, cb);
                return;
            },

            // Adding state we can just modify the metadata and return
            // since the timer isn't in the heap yet.
            .adding => {
                c.op.timer.next = self.timer_next(next_ms);
                c.userdata = userdata;
                c.callback = cb;
                return;
            },

            .active => {
                // Update the reset time for the timer to the desired time
                // along with all the callbacks.
                c.op.timer.reset = self.timer_next(next_ms);
                c.userdata = userdata;
                c.callback = cb;

                // If the cancellation is active, we assume its for this timer
                // and do nothing.
                if (c_cancel.state() == .active) return;
                assert(c_cancel.state() == .dead and c.state() == .active);
                c_cancel.* = .{ .op = .{ .cancel = .{ .c = c } } };
                self.add(c_cancel);
            },
        }
    }

    fn timer_next(self: *Loop, next_ms: u64) posix.timespec {
        // Only compile-time tests supply their own clock sample.
        if (!builtin.is_test or !@inComptime()) self.update_now();
        return timer_deadline.after_ms(self.cached_now, next_ms);
    }

    fn done(self: *Loop) bool {
        return self.flags.stopped or (self.active == 0 and
            self.submissions.empty() and
            self.completions.empty());
    }

    /// Start the completion. This returns true if the Kevent was set
    /// and should be queued.
    fn start(self: *Loop, c: *Completion, ev: *Kevent) bool {
        const StartAction = union(enum) {
            /// We have set the kevent out parameter
            kevent: void,

            // We are a timer,
            timer: void,

            // We are a cancellation
            cancel: void,

            // We want to run on the threadpool
            threadpool: void,

            /// We have a result code from making a system call now.
            result: i32,
        };

        const action: StartAction = if (c.flags.threadpool) .{
            .threadpool = {},
        } else switch (c.op) {
            .noop => {
                c.flags.state = .dead;
                return false;
            },

            .cancel => action: {
                // Queue the cancel
                break :action .{ .cancel = {} };
            },

            .accept => action: {
                ev.* = c.kevent().?;
                break :action .{ .kevent = {} };
            },

            .connect => |*v| action: {
                while (true) {
                    const result = posix.system.connect(v.socket, &v.addr.any, v.addr.getOsSockLen());
                    switch (posix.errno(result)) {
                        // Interrupt, try again
                        .INTR => continue,

                        // This means the connect is blocked and in progress.
                        // We register for the write event which will let us know
                        // when it is complete.
                        .AGAIN, .INPROGRESS => {
                            ev.* = c.kevent().?;
                            break :action .{ .kevent = {} };
                        },

                        // Any other error we report
                        else => |errno| break :action .{ .result = errno_to_result(errno) },
                    }
                }
            },

            .write => action: {
                ev.* = c.kevent().?;
                break :action .{ .kevent = {} };
            },

            .pwrite => action: {
                ev.* = c.kevent().?;
                break :action .{ .kevent = {} };
            },

            .read => action: {
                ev.* = c.kevent().?;
                break :action .{ .kevent = {} };
            },

            .pread => action: {
                ev.* = c.kevent().?;
                break :action .{ .kevent = {} };
            },

            .send => action: {
                ev.* = c.kevent().?;
                break :action .{ .kevent = {} };
            },

            .recv => action: {
                ev.* = c.kevent().?;
                break :action .{ .kevent = {} };
            },

            .sendto => action: {
                ev.* = c.kevent().?;
                break :action .{ .kevent = {} };
            },

            .recvfrom => action: {
                ev.* = c.kevent().?;
                break :action .{ .kevent = {} };
            },

            .machport => action: {
                ev.* = c.kevent().?;
                break :action .{ .kevent = {} };
            },

            .proc => action: {
                ev.* = c.kevent().?;
                break :action .{ .kevent = {} };
            },

            .shutdown => |v| action: {
                const result = posix.system.shutdown(v.socket, switch (v.how) {
                    .recv => posix.SHUT.RD,
                    .send => posix.SHUT.WR,
                    .both => posix.SHUT.RDWR,
                });

                if (result >= 0) {
                    break :action .{ .result = result };
                } else {
                    break :action .{ .result = errno_to_result(posix.errno(result)) };
                }
            },

            .close => |v| action: {
                xev_posix.close(v.fd);
                break :action .{ .result = 0 };
            },

            .timer => |*v| action: {
                // Point back to completion since we need this. In the future
                // we want to use @fieldParentPtr but https://github.com/ziglang/zig/issues/6611
                v.c = c;

                // Insert the timer into our heap.
                self.timers.insert(v);

                // We always run timers
                break :action .{ .timer = {} };
            },
        };

        switch (action) {
            .kevent,
            .timer,
            => {
                // Increase our active count so we now wait for this. We
                // assume it'll successfully queue. If it doesn't we handle
                // that later (see submit)
                self.active += 1;
                c.flags.state = .active;

                // We only return true if this is a kevent, since other
                // actions can come in here.
                return action == .kevent;
            },

            .cancel => {
                // We are considered an active completion.
                self.active += 1;
                c.flags.state = .active;

                // An earlier callback can cancel a later result in this batch.
                // Preserve that decision even after dispatch clears the result.
                const target = c.op.cancel.c;
                if (too_late(target)) {
                    c.result = .{ .cancel = error.TooLate };
                } else if (!target.flags.cancel_pending) {
                    target.flags.cancel_pending = true;
                    target.flags.dispatched = false;
                }
                self.cancellations.push(c);
                return false;
            },

            .threadpool => {
                // We need to mark this completion as active no matter
                // what happens below so that we mark is inactive with
                // completion handling.
                self.active += 1;
                c.flags.state = .active;

                // We need a thread pool otherwise we set an error on
                // our result and queue the completion.
                const pool = self.thread_pool orelse {
                    // We use EPERM as a way to note there is no thread
                    // pool. We can change this in the future if there is
                    // a better choice.
                    const eperm = errno_to_result(.PERM);
                    c.result = c.syscall_result(eperm);
                    self.completions.push(c);
                    return false;
                };

                // Setup our completion state so that the thread can
                // communicate back to our main thread.
                c.task_loop = self;
                c.task = .{ .callback = thread_perform };

                // Schedule it, from this point forward its not safe to touch c.
                pool.schedule(ThreadPool.Batch.from(&c.task));

                return false;
            },

            // A result is immediately available. Queue the completion to
            // be invoked.
            .result => |result| {
                c.result = c.syscall_result(result);
                self.completions.push(c);

                return false;
            },
        }
    }

    fn stop_completion(self: *Loop, c: *Completion) void {
        if (c.flags.state == .active) {
            assert(!c.flags.threadpool and c.result == null);

            // If this completion has a kevent associated with it, then
            // we must remove the kevent. We remove the kevent by adding it
            // to the submission queue (because its the same syscall) but
            // setting the state to deleting.
            if (c.kevent() != null) {
                self.active -= 1;
                c.flags.state = .deleting;
                self.submissions.push(c);
                return;
            }
        }

        // Inspect other operations. WARNING: the state can be ANYTHING
        // here so per op be sure to check the state flag.
        switch (c.op) {
            .timer => |*v| {
                if (c.flags.state == .active) {
                    // Remove from the heap so it never fires...
                    self.timers.remove(v);

                    // If we have reset set AND we got a cancellation result,
                    // that means that we were canceled so that we can update
                    // our expiration time.
                    if (v.reset) |r| {
                        v.next = r;
                        v.reset = null;
                        self.active -= 1;
                        self.add(c);
                        return;
                    }
                }

                // Add to our completions so we trigger the callback.
                c.result = .{ .timer = .cancel };
                c.flags.canceled = true;
                self.completions.push(c);

                // Note the timers state purposely remains ACTIVE so that
                // when we process the completion we decrement the
                // active count.
            },

            else => {},
        }
    }

    /// This is the main callback for the threadpool to perform work
    /// on completions for the loop.
    fn thread_perform(t: *ThreadPool.Task) void {
        const c: *Completion = @fieldParentPtr("task", t);

        // Do our task
        c.result = c.perform(null);

        // Add to our completion queue
        c.task_loop.thread_pool_completions.push(c);

        if (comptime builtin.target.os.tag.isDarwin()) {
            // Wake up our main loop
            c.task_loop.wakeup() catch {};
        }
    }

    /// Sends an empty message to this loop's mach port so that it wakes
    /// up if it is blocking on kevent().
    fn wakeup(self: *Loop) !void {
        try self.wakeup_state.wakeup();
    }
};

/// A completion is a request to perform some work with the loop.
pub const Completion = struct {
    /// Operation to execute.
    op: Operation = .{ .noop = {} },

    /// Userdata and callback for when the completion is finished.
    userdata: ?*anyopaque = null,
    callback: Callback = noopCallback,

    //---------------------------------------------------------------
    // Internal fields

    /// Intrusive queue field
    next: ?*Completion = null,

    /// Result code of the syscall. Only used internally in certain
    /// scenarios, should not be relied upon by program authors.
    result: ?Result = null,

    flags: packed struct {
        /// Watch state of this completion. We use this to determine whether
        /// we're active, adding, deleting, etc. This lets us add and delete
        /// multiple times before a loop tick and handle the state properly.
        state: State = .dead,

        /// Set this to true to schedule this operation on the thread pool.
        /// This can be set by anyone. If the operation is scheduled on
        /// the thread pool then it will NOT be registered with kqueue even
        /// if it is supported.
        threadpool: bool = false,

        /// A successful cancellation makes the target callback terminal.
        canceled: bool = false,

        /// A callback can run between enqueue and the next cancellation pass.
        cancel_pending: bool = false,
        dispatched: bool = false,
    } = .{},

    /// If scheduled on a thread pool, this will be set. This is NOT a
    /// reliable way to get access to the loop and shouldn't be used
    /// except internally.
    task: ThreadPool.Task = undefined,
    task_loop: *Loop = undefined,

    const State = enum(u3) {
        /// completion is not part of any loop
        dead = 0,

        /// completion is in the submission queue
        adding = 1,

        /// completion is in the deletion queue
        deleting = 2,

        /// completion is submitted with kqueue successfully
        active = 3,
    };

    fn begin_callback(c: *Completion) void {
        c.flags.state = .dead;
        c.flags.dispatched = c.flags.cancel_pending;
    }

    /// Returns the state of this completion. There are some things to
    /// be caution about when calling this function.
    ///
    /// First, this is only safe to call from the main thread. This cannot
    /// be called from any other thread.
    ///
    /// Second, if you are using default "undefined" completions, this will
    /// NOT return a valid value if you access it. You must zero your
    /// completion using ".{}". You only need to zero the completion once.
    /// Once the completion is in use, it will always be valid.
    ///
    /// Third, if you stop the loop (loop.stop()), the completions registered
    /// with the loop will NOT be reset to a dead state.
    pub fn state(self: Completion) CompletionState {
        return switch (self.flags.state) {
            .dead => .dead,
            .adding, .deleting, .active => .active,
        };
    }

    /// Returns a kevent for this completion, if any. Note that the
    /// kevent isn't immediately useful for all event types. For example,
    /// "connect" requires you to initiate the connection first.
    fn kevent(self: *Completion) ?Kevent {
        return switch (self.op) {
            .noop => unreachable,

            .cancel,
            .close,
            .timer,
            .shutdown,
            => null,

            .accept => |v| kevent_init(.{
                .ident = @intCast(v.socket),
                .filter = std.c.EVFILT.READ,
                .flags = std.c.EV.ADD | std.c.EV.ENABLE,
                .fflags = 0,
                .data = 0,
                .udata = @intFromPtr(self),
            }),

            .connect => |v| kevent_init(.{
                .ident = @intCast(v.socket),
                .filter = std.c.EVFILT.WRITE,
                .flags = std.c.EV.ADD | std.c.EV.ENABLE,
                .fflags = 0,
                .data = 0,
                .udata = @intFromPtr(self),
            }),

            .machport => if (comptime !builtin.os.tag.isDarwin()) return null else kevent: {
                // We can't use |*v| above because it crahses the Zig
                // compiler (as of 0.11.0-dev.1413). We can retry another time.
                const v = &self.op.machport;
                const slice: []u8 = switch (v.buffer) {
                    .slice => |slice| slice,
                    .array => |*arr| arr,
                };

                // The kevent below waits for a machport to have a message
                // available AND automatically reads the message into the
                // buffer since MACH_RCV_MSG is set.
                break :kevent .{
                    .ident = @as(c_uint, v.port),
                    .filter = std.c.EVFILT.MACHPORT,
                    .flags = std.c.EV.ADD | std.c.EV.ENABLE,
                    .fflags = darwin.MACH_RCV_MSG,
                    .data = 0,
                    .udata = @intFromPtr(self),
                    .ext = .{ @intFromPtr(slice.ptr), slice.len },
                };
            },

            .proc => |v| kevent_init(.{
                .ident = @intCast(v.pid),
                .filter = std.c.EVFILT.PROC,
                .flags = std.c.EV.ADD | std.c.EV.ENABLE,
                .fflags = v.flags,
                .data = 0,
                .udata = @intFromPtr(self),
            }),

            inline .write, .pwrite, .send, .sendto => |v| kevent_init(.{
                .ident = @intCast(v.fd),
                .filter = std.c.EVFILT.WRITE,
                .flags = std.c.EV.ADD | std.c.EV.ENABLE,
                .fflags = 0,
                .data = 0,
                .udata = @intFromPtr(self),
            }),

            inline .read, .pread, .recv, .recvfrom => |v| kevent_init(.{
                .ident = @intCast(v.fd),
                .filter = std.c.EVFILT.READ,
                .flags = std.c.EV.ADD | std.c.EV.ENABLE,
                .fflags = 0,
                .data = 0,
                .udata = @intFromPtr(self),
            }),
        };
    }

    /// Perform the operation associated with this completion. This will
    /// perform the full blocking operation for the completion.
    fn perform(self: *Completion, ev_: ?*const Kevent) Result {
        return switch (self.op) {
            .cancel,
            .noop,
            .timer,
            .shutdown,
            => {
                log.warn("perform op={s}", .{@tagName(self.op)});
                unreachable;
            },

            .accept => |*op| .{
                .accept = if (xev_posix.accept(
                    op.socket,
                    &op.addr,
                    &op.addr_size,
                    op.flags,
                )) |v|
                    v
                else |err|
                    err,
            },

            .connect => |*op| .{
                .connect = if (getsockoptError(op.socket)) {} else |err| err,
            },

            .write => |*op| .{
                .write = switch (op.buffer) {
                    .slice => |v| xev_posix.write(op.fd, v) catch |err| mapWriteError(err),
                    .array => |*v| xev_posix.write(op.fd, v.array[0..v.len]) catch |err| mapWriteError(err),
                },
            },

            .pwrite => |*op| .{
                .pwrite = switch (op.buffer) {
                    .slice => |v| xev_posix.pwrite(op.fd, v, op.offset) catch |err| mapWriteError(err),
                    .array => |*v| xev_posix.pwrite(op.fd, v.array[0..v.len], op.offset) catch |err| mapWriteError(err),
                },
            },

            .send => |*op| .{
                .send = switch (op.buffer) {
                    .slice => |v| xev_posix.send(op.fd, v, 0) catch |err| mapWriteError(err),
                    .array => |*v| xev_posix.send(op.fd, v.array[0..v.len], 0) catch |err| mapWriteError(err),
                },
            },

            .sendto => |*op| .{
                .sendto = switch (op.buffer) {
                    .slice => |v| xev_posix.sendto(op.fd, v, 0, &op.addr.any, op.addr.getOsSockLen()) catch |err| mapWriteError(err),
                    .array => |*v| xev_posix.sendto(op.fd, v.array[0..v.len], 0, &op.addr.any, op.addr.getOsSockLen()) catch |err| mapWriteError(err),
                },
            },

            .read => |*op| res: {
                const n_: ReadError!usize = switch (op.buffer) {
                    .slice => |v| if (v.len == 0) empty: {
                        const ev = ev_ orelse
                            break :res .{ .read = error.MissingKevent };
                        break :empty @intCast(ev.data);
                    } else xev_posix.read(op.fd, v) catch |err| mapReadError(err),
                    .array => |*v| xev_posix.read(op.fd, v) catch |err| mapReadError(err),
                };

                break :res .{
                    .read = if (n_) |n|
                        if (n == 0) error.EOF else n
                    else |err|
                        err,
                };
            },

            .pread => |*op| res: {
                const n_: ReadError!usize = switch (op.buffer) {
                    .slice => |v| if (v.len == 0) empty: {
                        const ev = ev_ orelse
                            break :res .{ .read = error.MissingKevent };
                        break :empty @intCast(ev.data);
                    } else xev_posix.pread(op.fd, v, op.offset) catch |err| mapReadError(err),
                    .array => |*v| xev_posix.pread(op.fd, v, op.offset) catch |err| mapReadError(err),
                };

                break :res .{
                    .pread = if (n_) |n|
                        if (n == 0) error.EOF else n
                    else |err|
                        err,
                };
            },

            .recv => |*op| res: {
                const n_: ReadError!usize = switch (op.buffer) {
                    .slice => |v| if (v.len == 0) empty: {
                        const ev = ev_ orelse
                            break :res .{ .read = error.MissingKevent };
                        break :empty @intCast(ev.data);
                    } else xev_posix.recv(op.fd, v, 0) catch |err| mapReadError(err),
                    .array => |*v| xev_posix.recv(op.fd, v, 0) catch |err| mapReadError(err),
                };

                break :res .{
                    .recv = if (n_) |n|
                        if (n == 0) error.EOF else n
                    else |err|
                        err,
                };
            },

            .recvfrom => |*op| res: {
                const buffer: []u8 = switch (op.buffer) {
                    .slice => |v| v,
                    .array => |*v| v,
                };
                const n_: ReadError!usize = if (buffer.len == 0) empty: {
                    const ev = ev_ orelse
                        break :res .{ .read = error.MissingKevent };
                    break :empty @intCast(ev.data);
                } else receive: {
                    // recvfrom overwrites the capacity with the peer length on each arm.
                    op.addr_size = @sizeOf(net.Address);
                    break :receive xev_posix.recvfrom(op.fd, buffer, 0, &op.addr.any, &op.addr_size) catch |err| mapReadError(err);
                };

                break :res .{
                    .recvfrom = if (n_) |n|
                        if (n == 0) error.EOF else n
                    else |err|
                        err,
                };
            },

            // Our machport operation ALWAYS has MACH_RCV set so there
            // is no operation to perform. kqueue automatically reads in
            // the mach message into the read buffer.
            .machport => .{
                .machport = {},
            },

            // For proc watching, it is identical to the syscall result.
            .proc => res: {
                const ev = ev_ orelse break :res .{ .proc = ProcError.MissingKevent };

                // If we have the exit status, we read it.
                if (ev.fflags & NOTE_EXIT_FLAGS > 0) {
                    const data: u32 = @intCast(ev.data);
                    if (posix.W.IFEXITED(data)) break :res .{
                        .proc = posix.W.EXITSTATUS(data),
                    };
                }

                break :res .{ .proc = 0 };
            },

            .close => |*op| res: {
                xev_posix.close(op.fd);
                break :res .{ .close = {} };
            },
        };
    }

    /// Returns the error result for the given result code. This is called
    /// in the situation that kqueue fails to enqueue the completion or
    /// a raw syscall fails.
    fn syscall_result(c: *Completion, r: i32) Result {
        const errno: posix.E = if (r >= 0) .SUCCESS else @fromBackingInt(@intCast(-r));
        return switch (c.op) {
            .noop => unreachable,

            .accept => .{
                .accept = switch (errno) {
                    .SUCCESS => r,
                    .CANCELED => error.Canceled,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .connect => .{
                .connect = switch (errno) {
                    .SUCCESS => {},
                    .CANCELED => error.Canceled,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .write => .{
                .write = switch (errno) {
                    .SUCCESS => @intCast(r),
                    .CANCELED => error.Canceled,
                    .PERM => error.PermissionDenied,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .pwrite => .{
                .pwrite = switch (errno) {
                    .SUCCESS => @intCast(r),
                    .CANCELED => error.Canceled,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .read => .{
                .read = switch (errno) {
                    .SUCCESS => if (r == 0) error.EOF else @intCast(r),
                    .CANCELED => error.Canceled,
                    .PERM => error.PermissionDenied,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .pread => .{
                .pread = switch (errno) {
                    .SUCCESS => if (r == 0) error.EOF else @intCast(r),
                    .CANCELED => error.Canceled,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .send => .{
                .send = switch (errno) {
                    .SUCCESS => @intCast(r),
                    .CANCELED => error.Canceled,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .recv => .{
                .recv = switch (errno) {
                    .SUCCESS => if (r == 0) error.EOF else @intCast(r),
                    .CANCELED => error.Canceled,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .sendto => .{
                .sendto = switch (errno) {
                    .SUCCESS => @intCast(r),
                    .CANCELED => error.Canceled,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .recvfrom => .{
                .recvfrom = switch (errno) {
                    .SUCCESS => @intCast(r),
                    .CANCELED => error.Canceled,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .machport => .{
                .machport = switch (errno) {
                    .SUCCESS => {},
                    .CANCELED => error.Canceled,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .proc => .{
                .proc = switch (errno) {
                    .SUCCESS => @intCast(r),
                    .CANCELED => error.Canceled,
                    .SRCH => ProcError.NoSuchProcess,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .shutdown => .{
                .shutdown = switch (errno) {
                    .SUCCESS => {},
                    .CANCELED => error.Canceled,
                    .NOTCONN => error.SocketUnconnected,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .close => .{
                .close = switch (errno) {
                    .SUCCESS => {},
                    .CANCELED => error.Canceled,
                    .PERM => error.ThreadPoolRequired,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .timer => .{
                .timer = switch (errno) {
                    // Success is impossible because timers don't execute syscalls.
                    .SUCCESS => unreachable,
                    .CANCELED => error.Canceled,
                    else => |err| posix.unexpectedErrno(err),
                },
            },

            .cancel => .{
                .cancel = switch (errno) {
                    .SUCCESS => {},
                    .CANCELED => error.Canceled,

                    // Syscall errors should not be possible since cancel
                    // doesn't run any syscalls.
                    else => |err| {
                        posix.unexpectedErrno(err) catch {};
                        unreachable;
                    },
                },
            },
        };
    }
};

/// The struct used for loop wakeup. This is only internal state.
const Wakeup = if (builtin.os.tag.isDarwin()) struct {
    const Self = @This();

    /// The mach port that this kqueue always has a filter for. Writing
    /// an empty message to this port can be used to wake up the loop
    /// at any time. Waking up the loop via this port won't trigger any
    /// particular completion, it just forces tick to cycle.
    mach_port: Async,
    mach_port_buffer: [32]u8 = undefined,

    fn init() !Self {
        const mach_port = try Async.init();
        errdefer mach_port.deinit();
        return .{ .mach_port = mach_port };
    }

    fn deinit(self: *Self) void {
        self.mach_port.deinit();
    }

    fn setup(self: *Self, kqueue_fd: posix.fd_t) !void {
        const events = [_]Kevent{.{
            .ident = @as(usize, @intCast(self.mach_port.port)),
            .filter = std.c.EVFILT.MACHPORT,
            .flags = std.c.EV.ADD | std.c.EV.ENABLE,
            .fflags = darwin.MACH_RCV_MSG,
            .data = 0,
            .udata = 0,
            .ext = .{
                @intFromPtr(&self.mach_port_buffer),
                self.mach_port_buffer.len,
            },
        }};
        const n = try kevent_syscall(
            kqueue_fd,
            &events,
            events[0..0],
            null,
        );
        assert(n == 0);
    }

    fn wakeup(self: *Self) !void {
        try self.mach_port.notify();
    }
} else struct {
    // TODO: We should use eventfd for FreeBSD. Until this is
    // implemented, loop wakeup will crash on BSD.
    const Self = @This();

    fn init() !Self {
        return .{};
    }

    fn deinit(self: *Self) void {
        _ = self;
    }

    fn setup(self: *Self, kqueue_fd: posix.fd_t) !void {
        _ = self;
        _ = kqueue_fd;
    }

    fn wakeup(self: *Self) !void {
        _ = self;
        @panic("wakeup not implemented on this platform");
    }
};

fn createKqueueFd() !posix.fd_t {
    const rc = posix.system.kqueue();
    switch (posix.errno(rc)) {
        .SUCCESS => return @intCast(rc),
        .MFILE => return error.ProcessFdQuotaExceeded,
        .NFILE => return error.SystemFdQuotaExceeded,
        else => |err| return posix.unexpectedErrno(err),
    }
}

fn mapReadError(err: anyerror) ReadError {
    return switch (err) {
        error.ConnectionResetByPeer => error.ConnectionResetByPeer,
        error.AccessDenied, error.PermissionDenied => error.PermissionDenied,
        error.WouldBlock => error.MissingKevent,
        else => error.Unexpected,
    };
}

fn mapWriteError(err: anyerror) WriteError {
    return switch (err) {
        error.AccessDenied, error.PermissionDenied => error.PermissionDenied,
        else => error.Unexpected,
    };
}

fn monotonicNanos() i128 {
    var ts: posix.timespec = undefined;
    switch (posix.errno(posix.system.clock_gettime(posix.CLOCK.MONOTONIC, &ts))) {
        .SUCCESS => {},
        else => unreachable,
    }
    return @as(i128, ts.sec) * std.time.ns_per_s + ts.nsec;
}

fn getsockoptError(socket: posix.socket_t) ConnectError!void {
    var err_code: c_int = 0;
    var err_len: posix.socklen_t = @sizeOf(c_int);
    const rc = std.c.getsockopt(socket, posix.SOL.SOCKET, posix.SO.ERROR, &err_code, &err_len);
    switch (posix.errno(rc)) {
        .SUCCESS => {},
        else => |err| return posix.unexpectedErrno(err),
    }

    if (err_code == 0) return;
    return switch (@as(posix.E, @fromBackingInt(@intCast(err_code)))) {
        .ADDRNOTAVAIL => error.AddressUnavailable,
        .AFNOSUPPORT => error.AddressFamilyUnsupported,
        .ACCES, .PERM => error.AccessDenied,
        .ALREADY, .INPROGRESS => error.ConnectionPending,
        .CONNREFUSED => error.ConnectionRefused,
        .CONNRESET => error.ConnectionResetByPeer,
        .HOSTUNREACH => error.HostUnreachable,
        .NETUNREACH => error.NetworkUnreachable,
        .TIMEDOUT => error.Timeout,
        .NETDOWN => error.NetworkDown,
        .NOBUFS, .NOMEM => error.SystemResources,
        else => error.Unexpected,
    };
}

pub const OperationType = enum {
    noop,
    accept,
    connect,
    read,
    write,
    pread,
    pwrite,
    send,
    recv,
    sendto,
    recvfrom,
    close,
    shutdown,
    timer,
    cancel,
    machport,
    proc,
};

/// All the supported operations of this event loop. These are always
/// backend-specific and therefore the structure and types change depending
/// on the underlying system in use. The high level operations are
/// done by initializing the request handles.
pub const Operation = union(OperationType) {
    noop: void,

    accept: struct {
        socket: posix.socket_t,
        addr: posix.sockaddr = undefined,
        addr_size: posix.socklen_t = @sizeOf(posix.sockaddr),
        flags: u32 = posix.SOCK.CLOEXEC,
    },

    connect: struct {
        socket: posix.socket_t,
        addr: net.Address,
    },

    read: struct {
        fd: posix.fd_t,
        buffer: ReadBuffer,
    },

    write: struct {
        fd: posix.fd_t,
        buffer: WriteBuffer,
    },

    pread: struct {
        fd: posix.fd_t,
        buffer: ReadBuffer,
        offset: u64,
    },

    pwrite: struct {
        fd: posix.fd_t,
        buffer: WriteBuffer,
        offset: u64,
    },

    send: struct {
        fd: posix.fd_t,
        buffer: WriteBuffer,
    },

    recv: struct {
        fd: posix.fd_t,
        buffer: ReadBuffer,
    },

    // Note: this is making our Completion quite large. We can follow
    // the pattern of io_uring and require another user-provided pointer
    // here for state to move all this stuff out to a pointer.
    sendto: struct {
        fd: posix.fd_t,
        buffer: WriteBuffer,
        addr: net.Address,
    },

    recvfrom: struct {
        fd: posix.fd_t,
        buffer: ReadBuffer,
        addr: net.Address = undefined,
        addr_size: posix.socklen_t = @sizeOf(net.Address),
    },

    close: struct {
        fd: posix.fd_t,
    },

    shutdown: struct {
        socket: posix.socket_t,
        how: std.Io.net.ShutdownHow = .both,
    },

    timer: Timer,

    /// Keep both completions and their buffers stable until both callbacks
    /// settle, in either order. A result already queued at add() belongs
    /// to the target callback, including any accepted fd. The loop checks
    /// undecided requests again at the next tick. Explicit submit() can
    /// commit and dispatch work before this check, even inside a callback.
    /// For committed results the cancel callback receives error.TooLate and the
    /// target retains its normal rearm rights. Successful cancellation
    /// suppresses rearm even if the target returns .rearm.
    cancel: struct {
        c: *Completion,
    },

    machport: if (!builtin.os.tag.isDarwin()) void else struct {
        port: posix.system.mach_port_name_t,
        buffer: ReadBuffer,
    },

    proc: struct {
        pid: posix.pid_t,
        flags: u32 = NOTE_EXIT_FLAGS,
    },
};

pub const Result = union(OperationType) {
    noop: void,
    accept: AcceptError!posix.socket_t,
    connect: ConnectError!void,
    read: ReadError!usize,
    write: WriteError!usize,
    pread: ReadError!usize,
    pwrite: WriteError!usize,
    send: WriteError!usize,
    recv: ReadError!usize,
    sendto: WriteError!usize,
    recvfrom: ReadError!usize,
    close: CloseError!void,
    shutdown: ShutdownError!void,
    timer: TimerError!TimerTrigger,
    cancel: CancelError!void,
    machport: MachPortError!void,
    proc: ProcError!u32,
};

const ThreadPoolError = error{
    ThreadPoolRequired,
    ThreadPoolUnsupported,
};

pub const CancelError = error{
    Canceled,
    /// The operation already owns a result or cannot be recalled.
    TooLate,
};

pub const AcceptError = KEventError || std.Io.net.Server.AcceptError || error{
    Canceled,
    Unexpected,
};

pub const ConnectError = KEventError || std.Io.net.IpAddress.ConnectError || error{
    Canceled,
    Unexpected,
};

pub const ReadError = KEventError || error{
    EOF,
    ConnectionResetByPeer,
    Canceled,
    MissingKevent,
    PermissionDenied,
    Unexpected,
};

pub const WriteError = KEventError || error{
    Canceled,
    PermissionDenied,
    Unexpected,
};

pub const MachPortError = KEventError || error{
    Canceled,
    Unexpected,
};

pub const ProcError = KEventError || error{
    Canceled,
    MissingKevent,
    Unexpected,
    NoSuchProcess,
};

pub const ShutdownError = std.Io.net.ShutdownError || error{
    Canceled,
    Unexpected,
};

pub const CloseError = ThreadPoolError || error{
    Canceled,
    Unexpected,
};

pub const TimerError = error{
    Canceled,
    Unexpected,
};

pub const TimerTrigger = enum {
    /// Unused with epoll
    request,

    /// Timer expired.
    expiration,

    /// Timer was canceled.
    cancel,
};

/// ReadBuffer are the various options for reading.
pub const ReadBuffer = union(enum) {
    /// Read into this slice.
    ///
    /// For zero-length slices, the event will notify of read readiness
    /// (similar to poll) rather than performing an explicit zero-length
    /// read which will always succeed regardless of if the fd is ready
    /// or not.
    slice: []u8,

    /// Read into this array, just set this to undefined and it will
    /// be populated up to the size of the array. This is an option because
    /// the other union members force a specific size anyways so this lets us
    /// use the other size in the union to support small reads without worrying
    /// about buffer allocation.
    ///
    /// To know the size read you have to use the return value of the
    /// read operations (i.e. recv).
    ///
    /// Note that the union at the time of this writing could accomodate a
    /// much larger fixed size array here but we want to retain flexiblity
    /// for future fields.
    array: [32]u8,

    // TODO: future will have vectors
};

/// WriteBuffer are the various options for writing.
pub const WriteBuffer = union(enum) {
    /// Write from this buffer.
    slice: []const u8,

    /// Write from this array. See ReadBuffer.array for why we support this.
    array: struct {
        array: [32]u8,
        len: usize,
    },

    // TODO: future will have vectors
};

/// Timer that is inserted into the heap.
const Timer = struct {
    /// The absolute time to fire this timer next.
    next: posix.timespec,

    /// Only used internally. If this is non-null and timer is
    /// CANCELLED, then the timer is rearmed automatically with this
    /// as the next time. The callback will not be called on the
    /// cancellation.
    reset: ?posix.timespec = null,

    /// Internal heap fields.
    heap: heap.IntrusiveField(Timer) = .{},

    /// We point back to completion for now. When issue[1] is fixed,
    /// we can juse use that from our heap fields.
    /// [1]: https://github.com/ziglang/zig/issues/6611
    c: *Completion = undefined,

    fn less(_: void, a: *const Timer, b: *const Timer) bool {
        return a.ns() < b.ns();
    }

    /// Returns the nanoseconds of this timer. Note that maxInt(u64) ns is
    /// 584 years so if we get any overflows we just use maxInt(u64). If
    /// any software is running in 584 years waiting on this timer...
    /// shame on me I guess... but I'll be dead.
    fn ns(self: *const Timer) u64 {
        assert(self.next.sec >= 0);
        assert(self.next.nsec >= 0);

        const max = std.math.maxInt(u64);
        const s_ns = std.math.mul(
            u64,
            @as(u64, @intCast(self.next.sec)),
            std.time.ns_per_s,
        ) catch return max;
        return std.math.add(u64, s_ns, @as(u64, @intCast(self.next.nsec))) catch
            return max;
    }
};

/// Kevent is either kevent_s or kevent64_s depending on the target platform.
/// This lets us support both Mac and non-Mac platforms.
const Kevent = switch (builtin.os.tag) {
    .ios, .macos, .visionos => posix.system.kevent64_s,
    .freebsd => std.c.Kevent,
    else => @compileError("kqueue not supported yet for target OS"),
};

/// kevent calls either kevent or kevent64 depending on the
/// target platform.
fn kevent_syscall(
    kq: i32,
    changelist: []const Kevent,
    eventlist: []Kevent,
    timeout: ?*const posix.timespec,
) KEventError!usize {
    // Normal Kevent? Just use the normal kevent syscall.
    if (Kevent == std.c.Kevent) {
        while (true) {
            const rc = posix.system.kevent(
                kq,
                changelist.ptr,
                std.math.cast(c_int, changelist.len) orelse return error.Overflow,
                eventlist.ptr,
                std.math.cast(c_int, eventlist.len) orelse return error.Overflow,
                timeout,
            );
            switch (posix.errno(rc)) {
                .SUCCESS => return @intCast(rc),
                .ACCES => return error.AccessDenied,
                .FAULT => unreachable,
                .BADF => unreachable, // Always a race condition.
                .INTR => continue,
                .INVAL => unreachable,
                .NOENT => return error.EventNotFound,
                .NOMEM => return error.SystemResources,
                .SRCH => return error.ProcessNotFound,
                else => unreachable,
            }
        }
    }

    // Otherwise, we have to call the kevent64 variant.
    while (true) {
        const rc = posix.system.kevent64(
            kq,
            changelist.ptr,
            std.math.cast(c_int, changelist.len) orelse return error.Overflow,
            eventlist.ptr,
            std.math.cast(c_int, eventlist.len) orelse return error.Overflow,
            .{},
            timeout,
        );
        switch (posix.errno(rc)) {
            .SUCCESS => return @intCast(rc),
            .ACCES => return error.AccessDenied,
            .FAULT => unreachable,
            .BADF => unreachable, // Always a race condition.
            .INTR => continue,
            .INVAL => unreachable,
            .NOENT => return error.EventNotFound,
            .NOMEM => return error.SystemResources,
            .SRCH => return error.ProcessNotFound,
            else => unreachable,
        }
    }
}

/// Converts a posix errno to the negative i32 format expected by syscall_result.
inline fn errno_to_result(errno: posix.E) i32 {
    return -@as(i32, @intCast(@backingInt(errno)));
}

/// kevent_init initializes a Kevent from a std.c.Kevent. This is used when
/// the "ext" fields are zero.
inline fn kevent_init(ev: std.c.Kevent) Kevent {
    if (Kevent == std.c.Kevent) return ev;

    return .{
        .ident = ev.ident,
        .filter = ev.filter,
        .flags = ev.flags,
        .fflags = ev.fflags,
        .data = ev.data,
        .udata = ev.udata,
        .ext = .{ 0, 0 },
    };
}

comptime {
    if (@sizeOf(Completion) > 256) {
        @compileLog(@sizeOf(Completion));
        unreachable;
    }
}

test "kqueue: loop time" {
    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    // should never init zero
    const now = loop.now();
    try testing.expect(now > 0);

    // should update on a loop tick
    while (now == loop.now()) try loop.run(.no_wait);
}

test "kqueue: stop" {
    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    // Add the timer
    var called = false;
    var c1: Completion = undefined;
    loop.timer(&c1, 1_000_000, &called, (struct {
        fn callback(ud: ?*anyopaque, l: *Loop, _: *Completion, r: Result) CallbackAction {
            _ = l;
            _ = r;
            const b: *bool = @ptrCast(ud.?);
            b.* = true;
            return .disarm;
        }
    }).callback);

    // Tick
    try loop.run(.no_wait);
    try testing.expect(!called);

    // Stop
    loop.stop();
    try loop.run(.until_done);
    try testing.expect(!called);
}

test "kqueue: timer" {
    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    // Add the timer
    var called = false;
    var c1: Completion = undefined;
    loop.timer(&c1, 1, &called, (struct {
        fn callback(
            ud: ?*anyopaque,
            l: *Loop,
            _: *Completion,
            r: Result,
        ) CallbackAction {
            _ = l;
            _ = r;
            const b: *bool = @ptrCast(ud.?);
            b.* = true;
            return .disarm;
        }
    }).callback);

    // Add another timer
    var called2 = false;
    var c2: Completion = undefined;
    loop.timer(&c2, 100_000, &called2, (struct {
        fn callback(
            ud: ?*anyopaque,
            l: *Loop,
            _: *Completion,
            r: Result,
        ) CallbackAction {
            _ = l;
            _ = r;
            const b: *bool = @ptrCast(ud.?);
            b.* = true;
            return .disarm;
        }
    }).callback);

    // State checking
    try testing.expect(c1.state() == .active);
    try testing.expect(c2.state() == .active);

    // Tick
    while (!called) try loop.run(.no_wait);
    try testing.expect(called);
    try testing.expect(!called2);

    // State checking
    try testing.expect(c1.state() == .dead);
    try testing.expect(c2.state() == .active);
}

test "kqueue: timer reset" {
    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    const cb: Callback = (struct {
        fn callback(
            ud: ?*anyopaque,
            l: *Loop,
            _: *Completion,
            r: Result,
        ) CallbackAction {
            _ = l;
            const v: *?TimerTrigger = @ptrCast(ud.?);
            v.* = r.timer catch unreachable;
            return .disarm;
        }
    }).callback;

    // Add the timer
    var trigger: ?TimerTrigger = null;
    var c1: Completion = undefined;
    loop.timer(&c1, 100_000, &trigger, cb);

    // We know timer won't be called from the timer test previously.
    try loop.run(.no_wait);
    try testing.expect(trigger == null);

    // Reset the timer
    var c_cancel: Completion = .{};
    loop.timer_reset(&c1, &c_cancel, 1, &trigger, cb);
    try testing.expect(c1.state() == .active);
    try testing.expect(c_cancel.state() == .active);

    // Run
    try loop.run(.until_done);
    try testing.expect(trigger.? == .expiration);
    try testing.expect(c1.state() == .dead);
    try testing.expect(c_cancel.state() == .dead);
}

test "kqueue: timer reset before tick" {
    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    const cb: Callback = (struct {
        fn callback(
            ud: ?*anyopaque,
            l: *Loop,
            _: *Completion,
            r: Result,
        ) CallbackAction {
            _ = l;
            const v: *?TimerTrigger = @ptrCast(ud.?);
            v.* = r.timer catch unreachable;
            return .disarm;
        }
    }).callback;

    // Add the timer
    var trigger: ?TimerTrigger = null;
    var c1: Completion = undefined;
    loop.timer(&c1, 100_000, &trigger, cb);

    // Reset the timer
    var c_cancel: Completion = .{};
    loop.timer_reset(&c1, &c_cancel, 1, &trigger, cb);
    try testing.expect(c1.state() == .active);
    try testing.expect(c_cancel.state() == .dead);

    // Run
    try loop.run(.until_done);
    try testing.expect(trigger.? == .expiration);
    try testing.expect(c1.state() == .dead);
    try testing.expect(c_cancel.state() == .dead);
}

test "kqueue: timer reset after trigger" {
    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    const cb: Callback = (struct {
        fn callback(
            ud: ?*anyopaque,
            l: *Loop,
            _: *Completion,
            r: Result,
        ) CallbackAction {
            _ = l;
            const v: *?TimerTrigger = @ptrCast(ud.?);
            v.* = r.timer catch unreachable;
            return .disarm;
        }
    }).callback;

    // Add the timer
    var trigger: ?TimerTrigger = null;
    var c1: Completion = undefined;
    loop.timer(&c1, 1, &trigger, cb);

    // Run the timer
    try loop.run(.until_done);
    try testing.expect(trigger.? == .expiration);
    try testing.expect(c1.state() == .dead);
    trigger = null;

    // Reset the timer
    var c_cancel: Completion = .{};
    loop.timer_reset(&c1, &c_cancel, 1, &trigger, cb);
    try testing.expect(c1.state() == .active);
    try testing.expect(c_cancel.state() == .dead);

    // Run
    try loop.run(.until_done);
    try testing.expect(trigger.? == .expiration);
    try testing.expect(c1.state() == .dead);
    try testing.expect(c_cancel.state() == .dead);
}

test "kqueue: timer cancellation" {
    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    // Add the timer
    var trigger: ?TimerTrigger = null;
    var c1: Completion = undefined;
    loop.timer(&c1, 100_000, &trigger, (struct {
        fn callback(
            ud: ?*anyopaque,
            l: *Loop,
            _: *Completion,
            r: Result,
        ) CallbackAction {
            _ = l;
            const ptr: *?TimerTrigger = @ptrCast(@alignCast(ud.?));
            ptr.* = r.timer catch unreachable;
            return .disarm;
        }
    }).callback);

    // Tick and verify we're not called.
    try loop.run(.no_wait);
    try testing.expect(trigger == null);

    // Cancel the timer
    var called = false;
    var c_cancel: Completion = .{
        .op = .{
            .cancel = .{
                .c = &c1,
            },
        },

        .userdata = &called,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                _ = r.cancel catch unreachable;
                const ptr: *bool = @ptrCast(@alignCast(ud.?));
                ptr.* = true;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_cancel);

    // Tick
    try loop.run(.until_done);
    try testing.expect(called);
    try testing.expect(trigger.? == .cancel);
}

test "kqueue: canceling a completed operation" {
    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    // Add the timer
    var trigger: ?TimerTrigger = null;
    var c1: Completion = undefined;
    loop.timer(&c1, 1, &trigger, (struct {
        fn callback(
            ud: ?*anyopaque,
            l: *Loop,
            _: *Completion,
            r: Result,
        ) CallbackAction {
            _ = l;
            const ptr: *?TimerTrigger = @ptrCast(@alignCast(ud.?));
            ptr.* = r.timer catch unreachable;
            return .disarm;
        }
    }).callback);

    // Tick and verify we're not called.
    try loop.run(.until_done);
    try testing.expect(trigger.? == .expiration);

    // Cancel the timer
    var called = false;
    var c_cancel: Completion = .{
        .op = .{
            .cancel = .{
                .c = &c1,
            },
        },

        .userdata = &called,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                _ = r.cancel catch unreachable;
                const ptr: *bool = @ptrCast(@alignCast(ud.?));
                ptr.* = true;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_cancel);

    // Tick
    try loop.run(.until_done);
    try testing.expect(called);
    try testing.expect(trigger.? == .expiration);
}

test "kqueue_read_preserves_error_mappings" {
    const testing = std.testing;
    try testing.expectEqual(error.PermissionDenied, mapReadError(error.PermissionDenied));
    try testing.expectEqual(error.PermissionDenied, mapReadError(error.AccessDenied));
    try testing.expectEqual(error.MissingKevent, mapReadError(error.WouldBlock));
    try testing.expectEqual(error.Unexpected, mapReadError(error.UnknownReadFailure));
    try testing.expectEqual(@as(anyerror, error.ConnectionResetByPeer), mapReadError(error.ConnectionResetByPeer));
}

test "kqueue_read_maps_peer_reset" {
    try check_peer_close(.reset, .before_submit, error.ConnectionResetByPeer);
}

test "kqueue_read_maps_fin_to_eof" {
    try check_peer_close(.fin, .before_submit, error.EOF);
}

test "kqueue_read_pending_peer_reset" {
    try check_peer_close(.reset, .pending, error.ConnectionResetByPeer);
}

test "kqueue_read_pending_fin_to_eof" {
    try check_peer_close(.fin, .pending, error.EOF);
}

const PeerClose = enum { reset, fin };
const CloseTiming = enum { before_submit, pending };

fn check_peer_close(mode: PeerClose, timing: CloseTiming, expected: anyerror) !void {
    const testing = std.testing;
    const Probe = struct {
        calls: usize = 0,
        result: ReadError!usize = undefined,

        fn record(ud: ?*anyopaque, _: *Loop, _: *Completion, result: Result) CallbackAction {
            const probe: *@This() = @ptrCast(@alignCast(ud.?));
            probe.calls += 1;
            probe.result = result.recv;
            return .disarm;
        }
    };

    var loop = try Loop.init(.{});
    defer loop.deinit();
    var address = try net.Address.parseIp4("127.0.0.1", 0);
    const listener = try xev_posix.socket(address.any.family, posix.SOCK.STREAM, 0);
    defer xev_posix.close(listener);
    try xev_posix.bind(listener, &address.any, address.getOsSockLen());
    try xev_posix.listen(listener, 1);
    var len = address.getOsSockLen();
    try xev_posix.getsockname(listener, &address.any, &len);

    var probe: Probe = .{};
    var buf: [1]u8 = undefined;
    var completion: Completion = .{};
    const server = connected: {
        const client = try xev_posix.socket(address.any.family, posix.SOCK.STREAM, 0);
        defer xev_posix.close(client);
        try xev_posix.connect(client, &address.any, len);
        if (mode == .reset) {
            const linger: std.c.linger = .{ .onoff = 1, .linger = 0 };
            try posix.setsockopt(client, posix.SOL.SOCKET, posix.SO.LINGER, std.mem.asBytes(&linger));
        }
        const fd = try xev_posix.accept(listener, &address.any, &len, 0);
        errdefer xev_posix.close(fd);
        completion = .{
            .op = .{ .recv = .{ .fd = fd, .buffer = .{ .slice = &buf } } },
            .userdata = &probe,
            .callback = Probe.record,
        };
        if (timing == .pending) {
            loop.add(&completion);
            try loop.submit();
            try testing.expect(completion.flags.state == .active);
            try testing.expect(completion.result == null);
            try testing.expectEqual(1, loop.active);
            try testing.expectEqual(0, probe.calls);
        }
        break :connected fd;
    };
    defer xev_posix.close(server);

    if (timing == .before_submit) loop.add(&completion);
    try loop.run(.until_done);
    try loop.run(.no_wait);
    try testing.expect(loop.done());
    try testing.expect(completion.state() == .dead);
    try testing.expectEqual(@as(usize, 1), probe.calls);
    try testing.expectError(expected, probe.result);
}

test "kqueue: socket accept/connect/send/recv/close" {
    const mem = std.mem;
    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    // Create a TCP server socket
    const address = try net.Address.parseIp4("127.0.0.1", 3131);
    const kernel_backlog = 1;
    var ln = try xev_posix.socket(address.any.family, posix.SOCK.STREAM | posix.SOCK.CLOEXEC, 0);
    errdefer xev_posix.close(ln);
    try posix.setsockopt(ln, posix.SOL.SOCKET, posix.SO.REUSEADDR, &mem.toBytes(@as(c_int, 1)));
    try xev_posix.bind(ln, &address.any, address.getOsSockLen());
    try xev_posix.listen(ln, kernel_backlog);

    // Create a TCP client socket
    var client_conn = try xev_posix.socket(
        address.any.family,
        posix.SOCK.NONBLOCK | posix.SOCK.STREAM | posix.SOCK.CLOEXEC,
        0,
    );
    errdefer xev_posix.close(client_conn);

    // Accept
    var server_conn: posix.socket_t = 0;
    var c_accept: Completion = .{
        .op = .{
            .accept = .{
                .socket = ln,
            },
        },

        .userdata = &server_conn,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                const conn = @as(*posix.socket_t, @ptrCast(@alignCast(ud.?)));
                conn.* = r.accept catch unreachable;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_accept);

    // Connect
    var connected = false;
    var c_connect: Completion = .{
        .op = .{
            .connect = .{
                .socket = client_conn,
                .addr = address,
            },
        },

        .userdata = &connected,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                _ = r.connect catch unreachable;
                const b = @as(*bool, @ptrCast(ud.?));
                b.* = true;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_connect);

    // Wait for the connection to be established
    try loop.run(.until_done);
    try testing.expect(server_conn > 0);
    try testing.expect(connected);

    // Send
    var c_send: Completion = .{
        .op = .{
            .send = .{
                .fd = client_conn,
                .buffer = .{ .slice = &[_]u8{ 1, 1, 2, 3, 5, 8, 13 } },
            },
        },

        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                _ = r.send catch unreachable;
                _ = ud;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_send);

    // Receive
    var recv_buf: [128]u8 = undefined;
    var recv_len: usize = 0;
    var c_recv: Completion = .{
        .op = .{
            .recv = .{
                .fd = server_conn,
                .buffer = .{ .slice = &recv_buf },
            },
        },

        .userdata = &recv_len,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                const ptr = @as(*usize, @ptrCast(@alignCast(ud.?)));
                ptr.* = r.recv catch unreachable;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_recv);

    // Wait for the send/receive
    try loop.run(.until_done);
    try testing.expectEqualSlices(u8, c_send.op.send.buffer.slice, recv_buf[0..recv_len]);

    // Shutdown
    var shutdown = false;
    var c_client_shutdown: Completion = .{
        .op = .{
            .shutdown = .{
                .socket = client_conn,
            },
        },

        .userdata = &shutdown,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                _ = r.shutdown catch unreachable;
                const ptr = @as(*bool, @ptrCast(@alignCast(ud.?)));
                ptr.* = true;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_client_shutdown);
    try loop.run(.until_done);
    try testing.expect(shutdown);

    // Read should be EOF
    var eof: ?bool = null;
    c_recv = .{
        .op = .{
            .recv = .{
                .fd = server_conn,
                .buffer = .{ .slice = &recv_buf },
            },
        },

        .userdata = &eof,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                const ptr = @as(*?bool, @ptrCast(@alignCast(ud.?)));
                ptr.* = if (r.recv) |_| false else |err| switch (err) {
                    error.EOF => true,
                    else => false,
                };
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_recv);

    try loop.run(.until_done);
    try testing.expect(eof.? == true);

    // Close
    var c_client_close: Completion = .{
        .op = .{
            .close = .{
                .fd = client_conn,
            },
        },

        .userdata = &client_conn,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                _ = r.close catch unreachable;
                const ptr = @as(*posix.socket_t, @ptrCast(@alignCast(ud.?)));
                ptr.* = 0;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_client_close);

    var c_server_close: Completion = .{
        .op = .{
            .close = .{
                .fd = ln,
            },
        },

        .userdata = &ln,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                _ = r.close catch unreachable;
                const ptr = @as(*posix.socket_t, @ptrCast(@alignCast(ud.?)));
                ptr.* = 0;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_server_close);

    // Wait for the sockets to close
    try loop.run(.until_done);
    try testing.expect(ln == 0);
    try testing.expect(client_conn == 0);
}

test "kqueue: file IO on thread pool" {
    if (builtin.os.tag != .macos) return error.SkipZigTest;
    const testing = std.testing;
    const io = testing.io;

    var tpool = ThreadPool.init(.{});
    defer tpool.deinit();
    defer tpool.shutdown();
    var loop = try Loop.init(.{ .thread_pool = &tpool });
    defer loop.deinit();

    // Create our file
    const path = "test_watcher_file";
    const f = try std.Io.Dir.cwd().createFile(io, path, .{
        .read = true,
        .truncate = true,
    });
    defer f.close(io);
    defer std.Io.Dir.cwd().deleteFile(io, path) catch {};

    // Perform a write and then a read
    var write_buf = [_]u8{ 1, 1, 2, 3, 5, 8, 13 };
    var c_write: Completion = .{
        .op = .{
            .write = .{
                .fd = f.handle,
                .buffer = .{ .slice = &write_buf },
            },
        },

        .flags = .{ .threadpool = true },

        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = ud;
                _ = l;
                _ = c;
                _ = r.write catch unreachable;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_write);

    // Wait for the write
    try loop.run(.until_done);

    // Make sure the data is on disk
    try f.sync(io);

    const f2 = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer f2.close(io);

    // Read
    var read_buf: [128]u8 = undefined;
    var read_len: usize = 0;
    var c_read: Completion = .{
        .op = .{
            .read = .{
                .fd = f2.handle,
                .buffer = .{ .slice = &read_buf },
            },
        },

        .flags = .{ .threadpool = true },

        .userdata = &read_len,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                const ptr = @as(*usize, @ptrCast(@alignCast(ud.?)));
                ptr.* = r.read catch unreachable;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_read);

    // Wait for the send/receive
    try loop.run(.until_done);
    try testing.expectEqualSlices(u8, &write_buf, read_buf[0..read_len]);
}

test "kqueue: mach port" {
    if (builtin.os.tag != .macos) return error.SkipZigTest;

    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    // Allocate the port
    const mach_self = posix.system.mach_task_self();
    var mach_port: posix.system.mach_port_name_t = undefined;
    try testing.expectEqual(
        darwin.KernE.SUCCESS,
        darwin.getKernError(posix.system.mach_port_allocate(
            mach_self,
            posix.system.MACH.PORT.RIGHT.RECEIVE,
            &mach_port,
        )),
    );
    defer _ = posix.system.mach_port_deallocate(mach_self, mach_port);

    // Add the waiter
    var called = false;
    var c_wait: Completion = .{
        .op = .{
            .machport = .{
                .port = mach_port,
                .buffer = .{ .array = undefined },
            },
        },

        .userdata = &called,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                _ = r.machport catch unreachable;
                const b = @as(*bool, @ptrCast(ud.?));
                b.* = true;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_wait);

    // Tick so we submit... should not call since we never sent.
    try loop.run(.no_wait);
    try testing.expect(!called);

    // Send a message to the port
    var msg: darwin.mach_msg_header_t = .{
        .msgh_bits = @backingInt(posix.system.MACH.MSG.TYPE.MAKE_SEND_ONCE),
        .msgh_size = @sizeOf(darwin.mach_msg_header_t),
        .msgh_remote_port = mach_port,
        .msgh_local_port = darwin.MACH_PORT_NULL,
        .msgh_voucher_port = undefined,
        .msgh_id = undefined,
    };
    try testing.expectEqual(darwin.MachMsgE.SUCCESS, darwin.getMachMsgError(
        darwin.mach_msg(
            &msg,
            darwin.MACH_SEND_MSG,
            msg.msgh_size,
            0,
            darwin.MACH_PORT_NULL,
            darwin.MACH_MSG_TIMEOUT_NONE,
            darwin.MACH_PORT_NULL,
        ),
    ));

    // We should receive now!
    try loop.run(.until_done);
    try testing.expect(called);

    // We should not receive again
    called = false;
    loop.add(&c_wait);

    // Tick so we submit... should not call since we never sent.
    try loop.run(.no_wait);
    try testing.expect(!called);
}

test "kqueue: timer armed from delayed callback must not fire early" {
    if (builtin.os.tag != .macos) return error.SkipZigTest;

    const testing = std.testing;

    const send_delay_ms: u64 = 50;
    const timer_delay_ms: u64 = 20;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    // Allocate the port used to wake the loop after a delayed send.
    const mach_self = posix.system.mach_task_self();
    var mach_port: posix.system.mach_port_name_t = undefined;
    try testing.expectEqual(
        darwin.KernE.SUCCESS,
        darwin.getKernError(posix.system.mach_port_allocate(
            mach_self,
            posix.system.MACH.PORT.RIGHT.RECEIVE,
            &mach_port,
        )),
    );
    defer _ = posix.system.mach_port_deallocate(mach_self, mach_port);

    const State = struct {
        timer_started_ns: i128 = 0,
        timer_fired_ns: i128 = 0,
        timer_trigger: ?TimerTrigger = null,
        timer_completion: Completion = undefined,
    };

    var state: State = .{};

    const timer_cb: Callback = (struct {
        fn callback(
            ud: ?*anyopaque,
            _: *Loop,
            _: *Completion,
            r: Result,
        ) CallbackAction {
            const s: *State = @ptrCast(@alignCast(ud.?));
            s.timer_fired_ns = monotonicNanos();
            s.timer_trigger = r.timer catch unreachable;
            return .disarm;
        }
    }).callback;

    var c_wait: Completion = .{
        .op = .{
            .machport = .{
                .port = mach_port,
                .buffer = .{ .array = undefined },
            },
        },

        .userdata = &state,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                _: *Completion,
                r: Result,
            ) CallbackAction {
                _ = r.machport catch unreachable;
                const s: *State = @ptrCast(@alignCast(ud.?));
                s.timer_started_ns = monotonicNanos();
                l.timer(&s.timer_completion, timer_delay_ms, s, timer_cb);
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_wait);

    // Send to the mach port only after the loop has been blocked for a while.
    const sender = try std.Thread.spawn(.{}, (struct {
        fn run(port: posix.system.mach_port_name_t) void {
            std.Io.sleep(
                std.Io.Threaded.global_single_threaded.io(),
                .fromMilliseconds(@intCast(send_delay_ms)),
                .awake,
            ) catch unreachable;

            var msg: darwin.mach_msg_header_t = .{
                .msgh_bits = @backingInt(posix.system.MACH.MSG.TYPE.MAKE_SEND_ONCE),
                .msgh_size = @sizeOf(darwin.mach_msg_header_t),
                .msgh_remote_port = port,
                .msgh_local_port = darwin.MACH_PORT_NULL,
                .msgh_voucher_port = undefined,
                .msgh_id = undefined,
            };

            const rc = darwin.mach_msg(
                &msg,
                darwin.MACH_SEND_MSG,
                msg.msgh_size,
                0,
                darwin.MACH_PORT_NULL,
                darwin.MACH_MSG_TIMEOUT_NONE,
                darwin.MACH_PORT_NULL,
            );
            assert(darwin.getMachMsgError(rc) == darwin.MachMsgE.SUCCESS);
        }
    }).run, .{mach_port});
    defer sender.join();

    try loop.run(.until_done);

    try testing.expect(state.timer_trigger.? == .expiration);

    const elapsed_ns = state.timer_fired_ns - state.timer_started_ns;
    const elapsed_ms: i128 = @divFloor(elapsed_ns, std.time.ns_per_ms);
    try testing.expect(elapsed_ms >= @as(i128, @intCast(timer_delay_ms)));
}

test "kqueue: cancel after a rearm of a completion reported at submit" {
    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    var fds: [2]posix.fd_t = undefined;
    try testing.expectEqual(@as(c_int, 0), std.c.pipe(&fds));
    defer _ = std.c.close(fds[0]);
    defer _ = std.c.close(fds[1]);

    // Readable before submission, so submit's event list reports it and the
    // callback runs from the completion queue.
    try testing.expectEqual(@as(isize, 1), std.c.write(fds[1], "a", 1));

    const State = struct { reads: usize = 0, canceled: bool = false };
    var state: State = .{};
    var buf: [1]u8 = undefined;
    var c: Completion = .{
        .op = .{ .read = .{ .fd = fds[0], .buffer = .{ .slice = &buf } } },
        .userdata = &state,
        .callback = (struct {
            fn callback(ud: ?*anyopaque, _: *Loop, _: *Completion, r: Result) CallbackAction {
                const s = @as(*State, @ptrCast(@alignCast(ud.?)));
                _ = r.read catch |err| {
                    s.canceled = err == error.Canceled;
                    return .disarm;
                };
                s.reads += 1;
                return .rearm;
            }
        }).callback,
    };
    loop.add(&c);
    try loop.run(.no_wait);
    try testing.expectEqual(@as(usize, 1), state.reads);
    try testing.expect(c.state() == .active);

    var cancel: Completion = .{
        .op = .{ .cancel = .{ .c = &c } },
        .callback = (struct {
            fn callback(_: ?*anyopaque, _: *Loop, _: *Completion, r: Result) CallbackAction {
                _ = r.cancel catch unreachable;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&cancel);
    try loop.run(.no_wait);
    try testing.expect(state.canceled);

    // Cancelled, so new data must not reach the callback.
    try testing.expectEqual(@as(isize, 1), std.c.write(fds[1], "b", 1));
    try loop.run(.no_wait);
    try testing.expectEqual(@as(usize, 1), state.reads);
    try testing.expectEqual(@as(usize, 0), loop.active);
}

test "kqueue: a still-readable completion is queued once across submits" {
    const testing = std.testing;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    var fds: [2]posix.fd_t = undefined;
    try testing.expectEqual(@as(c_int, 0), std.c.pipe(&fds));
    defer _ = std.c.close(fds[0]);
    defer _ = std.c.close(fds[1]);
    var other_fds: [2]posix.fd_t = undefined;
    try testing.expectEqual(@as(c_int, 0), std.c.pipe(&other_fds));
    defer _ = std.c.close(other_fds[0]);
    defer _ = std.c.close(other_fds[1]);

    // Two bytes with a one-byte buffer: submit() reads the first, and the
    // descriptor stays readable, so the next kevent call reports it again
    // while the completion is still waiting in the completion queue.
    try testing.expectEqual(@as(isize, 2), std.c.write(fds[1], "ab", 2));
    try testing.expectEqual(@as(isize, 1), std.c.write(other_fds[1], "x", 1));

    const State = struct {
        buf: [1]u8 = undefined,
        seen: [4]u8 = undefined,
        reads: usize = 0,
    };
    var state: State = .{};
    var c: Completion = .{
        .op = .{ .read = .{ .fd = fds[0], .buffer = .{ .slice = &state.buf } } },
        .userdata = &state,
        .callback = (struct {
            fn callback(ud: ?*anyopaque, _: *Loop, _: *Completion, r: Result) CallbackAction {
                const s = @as(*State, @ptrCast(@alignCast(ud.?)));
                _ = r.read catch return .disarm;
                s.seen[s.reads] = s.buf[0];
                s.reads += 1;
                return if (s.reads < 2) .rearm else .disarm;
            }
        }).callback,
    };
    var other_buf: [1]u8 = undefined;
    var other: Completion = .{
        .op = .{ .read = .{ .fd = other_fds[0], .buffer = .{ .slice = &other_buf } } },
        .callback = (struct {
            fn callback(_: ?*anyopaque, _: *Loop, _: *Completion, _: Result) CallbackAction {
                return .disarm;
            }
        }).callback,
    };

    loop.add(&c);
    try loop.submit();
    loop.add(&other);
    try loop.submit();

    var ticks: usize = 0;
    while (state.reads < 2 and ticks < 16) : (ticks += 1) try loop.run(.no_wait);

    try testing.expectEqual(@as(usize, 2), state.reads);
    try testing.expectEqualSlices(u8, "ab", state.seen[0..2]);
}

test "kqueue: socket accept/cancel cancellation should decrease active count" {
    const mem = std.mem;
    const testing = std.testing;

    //if (true) return error.SkipZigTest;

    var loop = try Loop.init(.{});
    defer loop.deinit();

    // Create a TCP server socket
    const address = try net.Address.parseIp4("127.0.0.1", 3131);
    const kernel_backlog = 1;
    var ln = try xev_posix.socket(address.any.family, posix.SOCK.STREAM | posix.SOCK.CLOEXEC, 0);
    errdefer xev_posix.close(ln);
    try posix.setsockopt(ln, posix.SOL.SOCKET, posix.SO.REUSEADDR, &mem.toBytes(@as(c_int, 1)));
    try xev_posix.bind(ln, &address.any, address.getOsSockLen());
    try xev_posix.listen(ln, kernel_backlog);

    // Accept
    var server_conn: posix.socket_t = 0;
    var c_accept: Completion = .{
        .op = .{
            .accept = .{
                .socket = ln,
            },
        },

        .userdata = &server_conn,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                _: *Loop,
                _: *Completion,
                r: Result,
            ) CallbackAction {
                _ = ud;
                _ = r.accept catch |err| switch (err) {
                    error.Canceled => {},
                    else => @panic("wrong"),
                };
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_accept);
    try loop.run(.no_wait);
    try testing.expectEqual(@as(usize, 1), loop.active);

    var cancel_called = false;
    var c_cancel: Completion = .{
        .op = .{
            .cancel = .{
                .c = &c_accept,
            },
        },

        .userdata = &cancel_called,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                _: *Loop,
                _: *Completion,
                r: Result,
            ) CallbackAction {
                _ = r.cancel catch unreachable;
                const ptr = @as(*?bool, @ptrCast(@alignCast(ud.?)));
                ptr.* = true;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_cancel);

    try testing.expectEqual(@as(usize, 2), loop.active);
    try loop.run(.once);
    try testing.expect(cancel_called);

    // Both callbacks are called active count should be 0
    try testing.expectEqual(@as(usize, 0), loop.active);

    var c_server_close: Completion = .{
        .op = .{
            .close = .{
                .fd = ln,
            },
        },

        .userdata = &ln,
        .callback = (struct {
            fn callback(
                ud: ?*anyopaque,
                l: *Loop,
                c: *Completion,
                r: Result,
            ) CallbackAction {
                _ = l;
                _ = c;
                _ = r.close catch unreachable;
                const ptr = @as(*posix.socket_t, @ptrCast(@alignCast(ud.?)));
                ptr.* = 0;
                return .disarm;
            }
        }).callback,
    };
    loop.add(&c_server_close);

    // Wait for the sockets to close
    try loop.run(.until_done);
    try testing.expect(ln == 0);
}

fn make_pipe() ![2]posix.fd_t {
    var fds: [2]posix.fd_t = undefined;
    if (std.c.pipe(&fds) != 0) return error.Unexpected;
    return fds;
}

test "kqueue: nested submit does not requeue the current completion" {
    const testing = std.testing;
    var loop = try Loop.init(.{});
    defer loop.deinit();

    const data_pipe = try make_pipe();
    defer _ = std.c.close(data_pipe[0]);
    defer _ = std.c.close(data_pipe[1]);
    const dummy_pipe = try make_pipe();
    defer _ = std.c.close(dummy_pipe[0]);
    defer _ = std.c.close(dummy_pipe[1]);

    try testing.expectEqual(@as(isize, 2), std.c.write(data_pipe[1], "ab", 2));
    try testing.expectEqual(@as(isize, 1), std.c.write(dummy_pipe[1], "x", 1));

    const Context = struct {
        dummy: *Completion,
        reads: usize = 0,
        read_buffer: [1]u8 = undefined,
    };
    var dummy_reads: usize = 0;
    var dummy_buffer: [1]u8 = undefined;
    var dummy: Completion = .{
        .op = .{ .read = .{ .fd = dummy_pipe[0], .buffer = .{ .slice = &dummy_buffer } } },
        .userdata = &dummy_reads,
        .callback = (struct {
            fn callback(ud: ?*anyopaque, _: *Loop, _: *Completion, r: Result) CallbackAction {
                _ = r.read catch return .disarm;
                const count: *usize = @ptrCast(@alignCast(ud.?));
                count.* += 1;
                return .disarm;
            }
        }).callback,
    };
    var context: Context = .{ .dummy = &dummy };
    var current: Completion = .{
        .op = .{ .read = .{ .fd = data_pipe[0], .buffer = .{ .slice = &context.read_buffer } } },
        .userdata = &context,
        .callback = (struct {
            fn callback(ud: ?*anyopaque, event_loop: *Loop, _: *Completion, r: Result) CallbackAction {
                const ctx: *Context = @ptrCast(@alignCast(ud.?));
                _ = r.read catch return .disarm;
                ctx.reads += 1;
                if (ctx.reads == 1) {
                    event_loop.add(ctx.dummy);
                    event_loop.submit() catch unreachable;
                }
                return if (ctx.reads < 2) .rearm else .disarm;
            }
        }).callback,
    };

    loop.add(&current);
    try loop.submit();
    try loop.run(.until_done);

    try testing.expectEqual(@as(usize, 2), context.reads);
    try testing.expectEqual(@as(usize, 1), dummy_reads);
    try testing.expectEqual(@as(usize, 0), loop.active);
}

test "kqueue: nested submit does not double-dispatch an outer batch" {
    const testing = std.testing;
    var loop = try Loop.init(.{});
    defer loop.deinit();

    const first_pipe = try make_pipe();
    defer _ = std.c.close(first_pipe[0]);
    defer _ = std.c.close(first_pipe[1]);
    const second_pipe = try make_pipe();
    defer _ = std.c.close(second_pipe[0]);
    defer _ = std.c.close(second_pipe[1]);
    const dummy_pipe = try make_pipe();
    defer _ = std.c.close(dummy_pipe[0]);
    defer _ = std.c.close(dummy_pipe[1]);

    const Context = struct {
        dummy: *Completion,
        first_reads: usize = 0,
        second_reads: usize = 0,
        nested: bool = false,
        first_buffer: [1]u8 = undefined,
        second_buffer: [1]u8 = undefined,
    };
    var dummy_reads: usize = 0;
    var dummy_buffer: [1]u8 = undefined;
    var dummy: Completion = .{
        .op = .{ .read = .{ .fd = dummy_pipe[0], .buffer = .{ .slice = &dummy_buffer } } },
        .userdata = &dummy_reads,
        .callback = (struct {
            fn callback(ud: ?*anyopaque, _: *Loop, _: *Completion, r: Result) CallbackAction {
                _ = r.read catch return .disarm;
                const count: *usize = @ptrCast(@alignCast(ud.?));
                count.* += 1;
                return .disarm;
            }
        }).callback,
    };
    var context: Context = .{ .dummy = &dummy };
    var first: Completion = .{
        .op = .{ .read = .{ .fd = first_pipe[0], .buffer = .{ .slice = &context.first_buffer } } },
        .userdata = &context,
        .callback = (struct {
            fn callback(ud: ?*anyopaque, event_loop: *Loop, _: *Completion, r: Result) CallbackAction {
                const ctx: *Context = @ptrCast(@alignCast(ud.?));
                _ = r.read catch return .disarm;
                ctx.first_reads += 1;
                if (!ctx.nested) {
                    ctx.nested = true;
                    event_loop.add(ctx.dummy);
                    event_loop.submit() catch unreachable;
                }
                return .disarm;
            }
        }).callback,
    };
    var second: Completion = .{
        .op = .{ .read = .{ .fd = second_pipe[0], .buffer = .{ .slice = &context.second_buffer } } },
        .userdata = &context,
        .callback = (struct {
            fn callback(ud: ?*anyopaque, event_loop: *Loop, _: *Completion, r: Result) CallbackAction {
                const ctx: *Context = @ptrCast(@alignCast(ud.?));
                _ = r.read catch return .disarm;
                ctx.second_reads += 1;
                if (!ctx.nested) {
                    ctx.nested = true;
                    event_loop.add(ctx.dummy);
                    event_loop.submit() catch unreachable;
                }
                return .disarm;
            }
        }).callback,
    };

    loop.add(&first);
    loop.add(&second);
    try loop.submit();
    try testing.expectEqual(@as(isize, 1), std.c.write(first_pipe[1], "a", 1));
    try testing.expectEqual(@as(isize, 1), std.c.write(second_pipe[1], "b", 1));
    try testing.expectEqual(@as(isize, 1), std.c.write(dummy_pipe[1], "x", 1));

    try loop.run(.no_wait);
    try loop.run(.until_done);

    try testing.expectEqual(@as(usize, 1), context.first_reads);
    try testing.expectEqual(@as(usize, 1), context.second_reads);
    try testing.expectEqual(@as(usize, 1), dummy_reads);
    try testing.expectEqual(@as(usize, 0), loop.active);
}

test "kqueue: EV_ERROR balances the active count" {
    const testing = std.testing;
    var loop = try Loop.init(.{});
    defer loop.deinit();

    const pipe_fds = try make_pipe();
    try testing.expectEqual(@as(c_int, 0), std.c.close(pipe_fds[0]));
    try testing.expectEqual(@as(c_int, 0), std.c.close(pipe_fds[1]));

    var invalid_buffer: [1]u8 = undefined;
    var read_completion: Completion = .{
        .op = .{ .read = .{ .fd = pipe_fds[0], .buffer = .{ .slice = &invalid_buffer } } },
        .userdata = null,
        .callback = (struct {
            fn callback(_: ?*anyopaque, _: *Loop, _: *Completion, r: Result) CallbackAction {
                _ = r.read catch {};
                return .disarm;
            }
        }).callback,
    };

    loop.add(&read_completion);
    try loop.run(.no_wait);
    try testing.expectEqual(@as(usize, 0), loop.active);
}

test "kqueue: rearm from a non-kqueue completion resubmits" {
    const testing = std.testing;
    var loop = try Loop.init(.{});
    defer loop.deinit();

    const first_pipe = try make_pipe();
    defer _ = std.c.close(first_pipe[1]);
    const second_pipe = try make_pipe();
    defer _ = std.c.close(second_pipe[1]);

    const Context = struct {
        second_fd: posix.fd_t,
        closes: usize = 0,
    };
    var context: Context = .{ .second_fd = second_pipe[0] };
    var close_completion: Completion = .{
        .op = .{ .close = .{ .fd = first_pipe[0] } },
        .userdata = &context,
        .callback = (struct {
            fn callback(ud: ?*anyopaque, _: *Loop, c: *Completion, r: Result) CallbackAction {
                _ = r.close catch unreachable;
                const ctx: *Context = @ptrCast(@alignCast(ud.?));
                ctx.closes += 1;
                if (ctx.closes == 1) {
                    c.op = .{ .close = .{ .fd = ctx.second_fd } };
                    return .rearm;
                }
                return .disarm;
            }
        }).callback,
    };

    loop.add(&close_completion);
    try loop.run(.no_wait);
    try loop.run(.no_wait);

    try testing.expectEqual(@as(usize, 2), context.closes);
    try testing.expectEqual(@as(usize, 0), loop.active);
}

test "kqueue: timer_carries_second" {
    var loop = try Loop.init(.{});
    defer loop.deinit();

    loop.update_now();
    const before = loop.now();
    const deadline = loop.timer_next(1002);
    try std.testing.expect(deadline.nsec < std.time.ns_per_s);
    const deadline_ms = deadline.sec * std.time.ms_per_s + @divFloor(deadline.nsec, std.time.ns_per_ms);
    try std.testing.expect(deadline_ms >= before + 1002);
    try std.testing.expectEqual(loop.now() + 1002, deadline_ms);
}

test "kqueue: timer_carries_second on arm" {
    const deadline = comptime blk: {
        var loop: Loop = undefined;
        loop.submissions = .{};
        loop.cached_now = .{ .sec = 4, .nsec = 999_500_000 };
        var completion: Completion = undefined;
        loop.timer(&completion, 1002, null, noopCallback);
        break :blk completion.op.timer.next;
    };
    try std.testing.expectEqual(6, deadline.sec);
    try std.testing.expectEqual(1_500_000, deadline.nsec);
}

const CancelProbe = struct {
    targets: usize = 0,
    cancels: usize = 0,
    failure: ?anyerror = null,
    outcome: ?Result = null,
    rearm: bool = false,
    closed: bool = false,

    fn record(ud: ?*anyopaque, _: *Loop, _: *Completion, r: Result) CallbackAction {
        const probe: *CancelProbe = @ptrCast(@alignCast(ud.?));
        if (r == .cancel) {
            probe.cancels += 1;
            r.cancel catch |err| {
                probe.failure = err;
            };
            return .disarm;
        }

        probe.targets += 1;
        probe.outcome = r;
        if (r == .accept) {
            const fd = r.accept catch return .disarm;
            probe.closed = std.c.close(fd) == 0;
        }
        return if (probe.rearm) .rearm else .disarm;
    }

    fn exercise(loop: *Loop, target: *Completion, probe: *CancelProbe, queued: bool) !void {
        target.callback = record;
        target.userdata = probe;
        loop.add(target);
        try loop.submit();
        try std.testing.expectEqual(queued, target.result != null);
        var cancel: Completion = .{
            .op = .{ .cancel = .{ .c = target } },
            .callback = record,
            .userdata = probe,
        };
        loop.add(&cancel);
        try loop.run(.no_wait);
        try std.testing.expectEqual(1, probe.targets);
        try std.testing.expectEqual(1, probe.cancels);
        try std.testing.expectEqual(0, loop.active);
        try std.testing.expect(loop.submissions.empty());
        try std.testing.expect(loop.completions.empty());
        try std.testing.expect(target.state() == .dead);
        try std.testing.expect(cancel.state() == .dead);
    }

    fn check_filter(loop: *Loop, writer: posix.fd_t) !void {
        try std.testing.expectEqual(1, std.c.write(writer, "b", 1));
        var events: [1]Kevent = undefined;
        const now = std.mem.zeroes(posix.timespec);
        try std.testing.expectEqual(0, try kevent_syscall(loop.kqueue_fd, &.{}, &events, &now));
    }
};

test "kqueue: queued_cancel_preserves_io pipe" {
    var loop = try Loop.init(.{});
    defer loop.deinit();
    const fds = try make_pipe();
    defer xev_posix.close(fds[0]);
    defer xev_posix.close(fds[1]);
    try std.testing.expectEqual(1, std.c.write(fds[1], "a", 1));
    var buf: [1]u8 = undefined;
    var read: Completion = .{ .op = .{ .read = .{ .fd = fds[0], .buffer = .{ .slice = &buf } } } };
    var probe: CancelProbe = .{};
    try CancelProbe.exercise(&loop, &read, &probe, true);
    try std.testing.expectEqual(1, try probe.outcome.?.read);
    try std.testing.expectEqualStrings("a", &buf);
    try CancelProbe.check_filter(&loop, fds[1]);
    try std.testing.expectEqual(@as(?anyerror, error.TooLate), probe.failure);
}

test "kqueue: queued_cancel_preserves_io accept" {
    var loop = try Loop.init(.{});
    defer loop.deinit();
    var addr = try net.Address.parseIp4("127.0.0.1", 0);
    const listener = try xev_posix.socket(addr.any.family, posix.SOCK.STREAM, 0);
    defer xev_posix.close(listener);
    try xev_posix.bind(listener, &addr.any, addr.getOsSockLen());
    try xev_posix.listen(listener, 1);
    var len = addr.getOsSockLen();
    try xev_posix.getsockname(listener, &addr.any, &len);
    const client = try xev_posix.socket(addr.any.family, posix.SOCK.STREAM, 0);
    defer xev_posix.close(client);
    try xev_posix.connect(client, &addr.any, len);

    // connect() can return before the listener is readable to zero-timeout submit().
    var pending = [_]posix.pollfd{.{ .fd = listener, .events = posix.POLL.IN, .revents = 0 }};
    try std.testing.expectEqual(1, try posix.poll(&pending, 5000));
    try std.testing.expect(pending[0].revents & posix.POLL.IN != 0);

    var accept: Completion = .{ .op = .{ .accept = .{ .socket = listener } } };
    var probe: CancelProbe = .{};
    try CancelProbe.exercise(&loop, &accept, &probe, true);
    const fd = try probe.outcome.?.accept;
    try std.testing.expect(probe.closed);
    try std.testing.expectEqual(posix.E.BADF, posix.errno(std.c.fcntl(fd, posix.F.GETFD)));
    try std.testing.expectEqual(@as(?anyerror, error.TooLate), probe.failure);
}

test "kqueue: queued_cancel_preserves_io shutdown and close" {
    var loop = try Loop.init(.{});
    defer loop.deinit();
    const fd = try xev_posix.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
    var shutdown: Completion = .{ .op = .{ .shutdown = .{ .socket = fd } } };
    var close: Completion = .{ .op = .{ .close = .{ .fd = fd } } };
    var first: CancelProbe = .{};
    var second: CancelProbe = .{};
    try CancelProbe.exercise(&loop, &shutdown, &first, true);
    try CancelProbe.exercise(&loop, &close, &second, true);
    try std.testing.expectError(error.SocketUnconnected, first.outcome.?.shutdown);
    try second.outcome.?.close;
    try std.testing.expectEqual(posix.E.BADF, posix.errno(std.c.fcntl(fd, posix.F.GETFD)));
    try std.testing.expectEqual(@as(?anyerror, error.TooLate), first.failure);
    try std.testing.expectEqual(@as(?anyerror, error.TooLate), second.failure);
}

test "kqueue: canceled_cannot_rearm" {
    var loop = try Loop.init(.{});
    defer loop.deinit();
    const fds = try make_pipe();
    defer xev_posix.close(fds[0]);
    defer xev_posix.close(fds[1]);
    var buf: [1]u8 = undefined;
    var read: Completion = .{ .op = .{ .read = .{ .fd = fds[0], .buffer = .{ .slice = &buf } } } };
    var probe: CancelProbe = .{ .rearm = true };
    try CancelProbe.exercise(&loop, &read, &probe, false);
    try std.testing.expectError(error.Canceled, probe.outcome.?.read);
    try std.testing.expect(probe.failure == null);
    try CancelProbe.check_filter(&loop, fds[1]);
}

test "kqueue: queued_cancel_preserves_io from an earlier callback" {
    var loop = try Loop.init(.{});
    defer loop.deinit();
    const first = try make_pipe();
    defer xev_posix.close(first[0]);
    defer xev_posix.close(first[1]);
    const second = try make_pipe();
    defer xev_posix.close(second[0]);
    defer xev_posix.close(second[1]);

    const Context = struct {
        cancel: *Completion,
        order: [3]u8 = @splat(0),
        calls: usize = 0,
        failure: ?anyerror = null,

        fn record(ud: ?*anyopaque, event_loop: *Loop, c: *Completion, r: Result) CallbackAction {
            const ctx: *@This() = @ptrCast(@alignCast(ud.?));
            const index = ctx.calls;
            ctx.calls += 1;
            if (index >= ctx.order.len) return .disarm;
            if (r == .cancel) {
                ctx.order[index] = 'C';
                r.cancel catch |err| {
                    ctx.failure = err;
                };
                return .disarm;
            }
            const n = r.read catch return .disarm;
            if (n != 1) return .disarm;
            ctx.order[index] = c.op.read.buffer.slice[0];
            if (ctx.order[index] == 'A') event_loop.add(ctx.cancel);
            return .disarm;
        }
    };

    var cancel: Completion = .{};
    var ctx: Context = .{ .cancel = &cancel };
    var buf: [2]u8 = undefined;
    var a: Completion = .{
        .op = .{ .read = .{ .fd = first[0], .buffer = .{ .slice = buf[0..1] } } },
        .callback = Context.record,
        .userdata = &ctx,
    };
    var b: Completion = .{
        .op = .{ .read = .{ .fd = second[0], .buffer = .{ .slice = buf[1..2] } } },
        .callback = Context.record,
        .userdata = &ctx,
    };
    cancel = .{ .op = .{ .cancel = .{ .c = &b } }, .callback = Context.record, .userdata = &ctx };

    // Separate submissions establish FIFO order independently of kevent ordering.
    // Reuse the same storage only after both callbacks have settled.
    for (0..2) |_| {
        ctx = .{ .cancel = &cancel };
        try std.testing.expectEqual(1, std.c.write(first[1], "A", 1));
        loop.add(&a);
        try loop.submit();
        try std.testing.expect(a.result != null);
        try std.testing.expectEqual(1, std.c.write(second[1], "B", 1));
        loop.add(&b);
        try loop.submit();
        try std.testing.expect(b.result != null);

        try loop.run(.no_wait);
        try loop.run(.no_wait);
        try std.testing.expectEqual(3, ctx.calls);
        try std.testing.expectEqualStrings("ABC", &ctx.order);
        try std.testing.expectEqual(@as(?anyerror, error.TooLate), ctx.failure);
        try std.testing.expectEqual(0, loop.active);
        try std.testing.expect(loop.done());
        try std.testing.expect(b.state() == .dead and cancel.state() == .dead);
    }
}

test "kqueue: queued_cancel_preserves_io across nested submit" {
    var loop = try Loop.init(.{});
    defer loop.deinit();
    const pipe = try make_pipe();

    const Context = struct {
        target: *Completion,
        cancel: *Completion,
        order: [3]u8 = @splat(0),
        calls: usize = 0,
        failure: ?anyerror = null,

        fn record(ud: ?*anyopaque, event_loop: *Loop, c: *Completion, r: Result) CallbackAction {
            const ctx: *@This() = @ptrCast(@alignCast(ud.?));
            const index = ctx.calls;
            ctx.calls += 1;
            if (index >= ctx.order.len) return .disarm;
            if (r == .cancel) {
                ctx.order[index] = 'C';
                r.cancel catch |err| {
                    ctx.failure = err;
                };
                return .disarm;
            }
            r.close catch return .disarm;
            if (c == ctx.target) {
                ctx.order[index] = 'B';
                return .disarm;
            }
            ctx.order[index] = 'A';
            event_loop.add(ctx.target);
            event_loop.add(ctx.cancel);
            event_loop.submit() catch |err| {
                ctx.failure = err;
            };
            return .disarm;
        }
    };

    var target: Completion = .{};
    var cancel: Completion = .{};
    var ctx: Context = .{ .target = &target, .cancel = &cancel };
    var first: Completion = .{
        .op = .{ .close = .{ .fd = pipe[0] } },
        .callback = Context.record,
        .userdata = &ctx,
    };
    target = .{ .op = .{ .close = .{ .fd = pipe[1] } }, .callback = Context.record, .userdata = &ctx };
    cancel = .{ .op = .{ .cancel = .{ .c = &target } }, .callback = Context.record, .userdata = &ctx };

    loop.add(&first);
    try loop.run(.no_wait);
    try std.testing.expectEqualStrings("AB", ctx.order[0..2]);
    try std.testing.expectEqual(2, ctx.calls);
    try std.testing.expectEqual(posix.E.BADF, posix.errno(std.c.fcntl(pipe[1], posix.F.GETFD)));
    try loop.run(.no_wait);
    try std.testing.expectEqualStrings("ABC", &ctx.order);
    try std.testing.expectEqual(3, ctx.calls);
    try std.testing.expectEqual(@as(?anyerror, error.TooLate), ctx.failure);
    try std.testing.expectEqual(0, loop.active);
    try std.testing.expect(loop.done());
}
