// port-lint: tests thread_pool.rs
package io.github.kotlinmania.futures.executor.threadpool

import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.sync.mpsc.syncChannel
import io.github.kotlinmania.rustlang.std.thread.functions.sleep

public class ThreadPoolInlineTests {
    @kotlin.test.Test
    public fun testDropAfterStart() {
        run {
            val (tx, rx) = syncChannel(2)
            ThreadPoolBuilder.new().poolSize(2).afterStart({ tx.send(1).unwrap() }).create().unwrap()
            // After ThreadPoolBuilder is deconstructed, the tx should be dropped
            // so that we can use rx as an iterator.
            val count = rx.intoIter().count()
            check(count == 2)
        }
        sleep(Duration.fromMillis(500uL))
        // wait for background threads closed: https://github.com/rust-lang/miri/issues/1371
    }
}
