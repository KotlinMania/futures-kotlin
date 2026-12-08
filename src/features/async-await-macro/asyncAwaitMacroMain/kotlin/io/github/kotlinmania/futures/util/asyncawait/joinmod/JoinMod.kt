// port-lint: source async_await/join_mod.rs
package io.github.kotlinmania.futures.util.asyncawait.joinmod

// The `join` macro.

private const val DOCUMENT_JOIN_MACRO_TEMPLATE: String = "\$join \$tryJoin"

internal fun documentJoinMacro(join: String = "", tryJoin: String = ""): String =
    arrayOf("\$join" to join, "\$tryJoin" to tryJoin).fold(DOCUMENT_JOIN_MACRO_TEMPLATE) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
