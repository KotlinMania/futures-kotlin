package io.github.kotlinmania.futures.macro

import io.github.kotlinmania.futures.macro.executor.test
import io.github.kotlinmania.futures.macro.join.join
import io.github.kotlinmania.futures.macro.join.tryJoin
import io.github.kotlinmania.futures.macro.select.select
import io.github.kotlinmania.futures.macro.select.selectBiased
import io.github.kotlinmania.futures.macro.streamselect.streamSelect
import io.github.kotlinmania.procmacro2.TokenStream
import io.github.kotlinmania.syn.Error

/**
 * The `join` macro.
 */
public fun joinInternal(input: TokenStream): TokenStream = join(input)

/**
 * The `tryJoin` macro.
 */
public fun tryJoinInternal(input: TokenStream): TokenStream = tryJoin(input)

/**
 * The `select` macro.
 */
public fun selectInternal(input: TokenStream): TokenStream = select(input)

/**
 * The `selectBiased` macro.
 */
public fun selectBiasedInternal(input: TokenStream): TokenStream = selectBiased(input)

// Note: Change this to doc comment once rustdoc bug fixed: https://github.com/rust-lang/futures-rs/pull/2435
// The `test` attribute.
public fun testInternal(input: TokenStream, item: TokenStream): TokenStream = test(input, item)

/**
 * The `streamSelect` macro.
 */
public fun streamSelectInternal(input: TokenStream): TokenStream = streamSelect(input).unwrapOrElse(Error::intoCompileError)
