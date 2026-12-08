// port-lint: source async_await/stream_select_mod.rs
package io.github.kotlinmania.futures.util.asyncawait.streamselectmod

// The `streamSelect` macro.

private const val STREAM_SELECT_TEMPLATE: String = "{ import asTarget futuresCrate; streamSelectInternal { \$(\$tokens) * } }"

/**
 * Combines several streams, all producing the same `Item` type, into one stream.
 * This is similar to `selectAll` but does not require the streams to all be the same type.
 * It also keeps the streams inline, and does not require `Holder<dynamic Stream>`s to be allocated.
 * Streams passed to this macro must be `Unpin`.
 *
 * If multiple streams are ready, one will be pseudo randomly selected at runtime.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.StreamExt
 * import futures.stream
 * import futures.stream.iter
 * import futures.streamSelect
 *
 * val endlessInts = { i -> iter(Vec.from(listOf(i)).intoIter().cycle()).fuse() }
 * var endlessNumbers = streamSelect(endlessInts(1), endlessInts(2), endlessInts(3))
 * when (endlessNumbers.next()) {
 *     1 -> println("Got a 1")
 *     2 -> println("Got a 2")
 *     3 -> println("Got a 3")
 *     else -> error("unreachable")
 * }
 * ```
 */

public fun streamSelect(tokens: String = ""): String =
    STREAM_SELECT_TEMPLATE.replace("\$tokens", tokens)
