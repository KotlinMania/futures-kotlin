// port-lint: source async_await/random.rs
package io.github.kotlinmania.futures.util.asyncawait.random

import io.github.kotlinmania.rustlang.core.cell.Cell
import io.github.kotlinmania.rustlang.core.hash.Hasher
import io.github.kotlinmania.rustlang.core.num.wrapping.Wrapping
import io.github.kotlinmania.rustlang.core.num.wrappingMul
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchAdd
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.swap

// Based on [Fisher–Yates shuffle].
//
// [Fisher–Yates shuffle]: https://en.wikipedia.org/wiki/Fisher–YatesShuffle
public fun <T> shuffle(slice: MutableList<T>) {
    for (i in ArrayDeque((1 until slice.size).reversed().toList())) {
        slice.swap(i, genIndex(i + 1))
    }
}

/**
 * Return a value from `0 .. n`.
 */
internal fun genIndex(n: Int): Int = (random() % n.toULong()).toInt()

/**
 * Pseudorandom number generator based on [xorshift*].
 *
 * [xorshift*]: https://en.wikipedia.org/wiki/Xorshift#xorshift*
 */
internal fun random(): ULong {
    fun prngSeed(): ULong {
        val COUNTER: AtomicUsize = AtomicUsize.new(0)
        // Any non-zero seed will do
        var seed = 0uL
        while (seed == 0uL) {
            val hasher = object : Hasher { private var state: ULong = 0xcbf29ce484222325uL; override fun finish(): ULong = state; override fun write(bytes: List<UByte>) { for (b in bytes) { state = (state xor b.toULong()) * 0x100000001b3uL } } }
            hasher.writeUsize(COUNTER.fetchAdd(1, Ordering.Relaxed))
            seed = hasher.finish()
        }
        return seed
    }
    val RNG: Cell<Wrapping<ULong>> = Cell.new(Wrapping(prngSeed()))
    return RNG.let({ rng ->
        var x = rng.get()
        check(x.value != 0)
        x = x xor (x shr 12)
        x = x xor (x shl 25)
        x = x xor (x shr 27)
        rng.set(x)
        x.value.wrappingMul(0x2545f4914f6cdd1d)
    })
}
