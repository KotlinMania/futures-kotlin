package io.github.kotlinmania.futures.util.future

import io.github.kotlinmania.rustlang.core.future.future.Future

// Just a helper function to ensure the futures we're returning all have the
// right implementations.
public fun <T, F> assertFuture(future: F): F where F : Future<T> = future
