package io.github.kotlinmania.futures.util.stream

import io.github.kotlinmania.futures.core.stream.Stream

// Just a helper function to ensure the streams we're returning all have the
// right implementations.
public fun <T, S> assertStream(stream: S): S where S : Stream<T> = stream
