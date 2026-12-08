// port-lint: source future/future/catch_unwind.rs
package io.github.kotlinmania.futures.util.future.future.catchunwind

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.RustAny
import io.github.kotlinmania.rustlang.core.panic.unwindsafe.AssertUnwindSafe
import io.github.kotlinmania.rustlang.core.result.Result

public fun <Output, Fut> CatchUnwind.Companion.new(future: Fut): CatchUnwind<Fut> where Fut : Future<Output> = CatchUnwind(future = future)

public fun <Output, Fut> CatchUnwind<Fut>.poll(cx: Context): Poll<Result<Output, RustAny>> where Fut : Future<Output> {
    val f = this.project().future
    return when (val tryResult = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({ f.poll(cx) }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.map({ Result.Ok(it) })
}
