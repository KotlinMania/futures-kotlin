// port-lint: tests task/panic_waker.rs
package io.github.kotlinmania.futures.test.task.panicwaker

import io.github.kotlinmania.rustlang.std.thread.functions.spawn

public class PanicWakerInlineTests {
    @kotlin.test.Test
    public fun issue2091CrossThreadSegfault() {
        val panic = kotlin.test.assertFails(block = fun() {
            val waker = spawn(::panicWakerRef).join().unwrap()
            waker.wakeByRef()
        })
        kotlin.test.assertTrue(panic.message?.contains("should not be woken") == true)
    }
}
