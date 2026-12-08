// port-lint: tests noop_waker.rs
package io.github.kotlinmania.futures.task.noopwaker

import io.github.kotlinmania.rustlang.std.thread.functions.spawn

// Utilities for creating zero-cost wakers that don't do anything.

public class NoopWakerStdInlineTests {
    @kotlin.test.Test
    public fun issue2091CrossThreadSegfault() {
        val waker = spawn(::noopWakerRef).join().unwrap()
        waker.wakeByRef()
    }
}
