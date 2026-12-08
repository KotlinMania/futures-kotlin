// port-lint: source stream/futures_unordered/abort.rs
package io.github.kotlinmania.futures.util.stream.futuresunordered.abort

public fun abort(s: String): Nothing {
    open class DoublePanic {
        public open fun drop() {
            error("panicking twice to abort the program")
        }
    }
    error("$s")
}
