// port-lint: tests lock/mutex.rs
package io.github.kotlinmania.futures.util.lock.mutex

import io.github.kotlinmania.rustlang.alloc.string.RustAllocString

public class MutexInlineTests {
    @kotlin.test.Test
    public fun testMutexGuardDebugNotRecurse() {
        val mutex = Mutex.new(42)
        val guard = mutex.tryLock()
        RustAllocString.from("$guard")
        val guard1 = MutexGuard.map(guard, { n -> n })
        RustAllocString.from("$guard1")
    }
}
