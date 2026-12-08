// port-lint: source unfold_state.rs
package io.github.kotlinmania.futures.util.unfoldstate

import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.pin.Pin

public fun <T, R> UnfoldState<T, R>.projectFuture(): Pin<R>? =
    when (val matchVal = this.project()) {
        is UnfoldStateProj.Future -> {
            val future = matchVal.future
            future
        }
        else -> null
    }

public fun <T, R> UnfoldState<T, R>.takeValue(): T? =
    when (this) {
        is UnfoldState.Value -> when (val matchVal = this.projectReplace(UnfoldState.Empty())) {
            is UnfoldStateProjReplace.Value -> {
                val value = matchVal.value
                value
            }
            else -> error("unreachable")
        }
        else -> null
    }
