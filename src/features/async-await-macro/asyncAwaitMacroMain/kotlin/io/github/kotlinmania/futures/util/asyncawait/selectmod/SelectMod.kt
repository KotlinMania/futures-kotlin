// port-lint: source async_await/select_mod.rs
package io.github.kotlinmania.futures.util.asyncawait.selectmod

// The `select` macro.

private const val DOCUMENT_SELECT_MACRO_TEMPLATE: String = "\$select"

private const val DOCUMENT_SELECT_MACRO_TEMPLATE_1: String = "documentSelectMacro(\$select); \$selectBiased"

internal fun documentSelectMacro(select: String = "", selectBiased: String = ""): String =
    when {
        select.isNotEmpty() && selectBiased.isNotEmpty() -> arrayOf("\$select" to select, "\$selectBiased" to selectBiased).fold(DOCUMENT_SELECT_MACRO_TEMPLATE_1) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
        select.isNotEmpty() -> DOCUMENT_SELECT_MACRO_TEMPLATE.replace("\$select", select)
        else -> ""
    }
