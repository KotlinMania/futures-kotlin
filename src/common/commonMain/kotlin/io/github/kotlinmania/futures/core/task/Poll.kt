// port-lint: source task/poll.rs
package io.github.kotlinmania.futures.core.task

private const val READY_TEMPLATE: String = "when \$e { task.Poll.Ready(t) -> t, task.Poll.Pending -> ret task.Poll.Pending, }"

/**
 * Extracts the successful type of a `Poll<T>`.
 *
 * This macro bakes in propagation of `Pending` signals by returning early.
 */

public fun ready(e: String = ""): String =
    READY_TEMPLATE.replace("\$e", e)
