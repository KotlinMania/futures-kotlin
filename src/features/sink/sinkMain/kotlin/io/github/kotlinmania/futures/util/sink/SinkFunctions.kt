package io.github.kotlinmania.futures.util.sink

import io.github.kotlinmania.futures.sink.Sink

// Just a helper function to ensure the sinks we're returning all have the
// right implementations.
public fun <T, E, S> assertSink(sink: S): S where S : Sink<T, E> = sink
