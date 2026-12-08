// port-lint: source future/future/map.rs
package io.github.kotlinmania.futures.util.future.future.map

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.fns.FnOnce1
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject

/**
 * Creates a new Map.
 */
public fun <Fut, F> new(future: Fut, f: F): Map<Fut, F> = Map.Incomplete(future = future, f = f)

public fun <Output, Fut, F, T> Map<Fut, F>.isTerminated(): Boolean where Fut : Future<Output>, F : FnOnce1<Output, T> =
    when (this) {
        is Map.Incomplete -> false
        is Map.Complete -> true
    }

public fun <Output, Fut, F, T> Map<Fut, F>.poll(cx: Context): Poll<T> where Fut : Future<Output>, F : FnOnce1<Output, T> =
    when (val matchVal = this.asMut().project()) {
        is MapProj.Incomplete -> {
            val future = matchVal.future
            val output = ready(future.poll(cx))
            when (val matchVal1 = this.projectReplace(Map.Complete())) {
                is MapProjReplace.Incomplete -> {
                    val f = matchVal1.f
                    Poll.Ready(f.callOnce(output))
                }
                is MapProjReplace.Complete -> error("unreachable")
            }
        }
        is MapProj.Complete -> {
            error("Map must not be polled after it returned `Poll::Ready`")
        }
    }
