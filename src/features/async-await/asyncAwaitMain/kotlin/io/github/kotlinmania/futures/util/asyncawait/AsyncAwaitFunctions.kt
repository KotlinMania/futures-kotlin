package io.github.kotlinmania.futures.util.asyncawait

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream

public fun <T> assertUnpin(arg0: T) {}

public fun <Output, T> assertFusedFuture(arg0: T) where T : Future<Output>, T : FusedFuture {}

public fun <T> assertFusedStream(arg0: T) where T : Stream, T : FusedStream {}
