// port-lint: source future/try_future/into_future.rs
package io.github.kotlinmania.futures.util.future.tryfuture.intofuture

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.result.Result

public fun <Fut> IntoFuture.Companion.new(future: Fut): IntoFuture<Fut> = IntoFuture(future = future)

public fun <Fut> IntoFuture<Fut>.isTerminated(): Boolean where Fut : TryFuture, Fut : FusedFuture = this.future.isTerminated()

public fun <Fut : TryFuture> IntoFuture<Fut>.poll(cx: Context): Poll<Result<Ok, Error>> = this.project().future.tryPoll(cx)
