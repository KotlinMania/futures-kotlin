// port-lint: tests lock.rs
package io.github.kotlinmania.futures.channel.lock

import io.github.kotlinmania.rustlang.core.mem.drop

// A "mutex" which only supports `tryLock`
//
// As a futures library the eventual call to an event loop should be the only
// thing that ever blocks, so this is assisted with a fast user-space
// implementation of a lock that can only have a `tryLock` operation.

public class LockInlineTests {
    @kotlin.test.Test
    public fun smoke() {
        val a = Lock.new(1)
        var a1 = a.tryLock()!!
        check(a.tryLock() == null)
        check(a1 == 1)
        a1 = 2
        drop(a1)
        check(a.tryLock()!! == 2)
        check(a.tryLock()!! == 2)
    }
}
