// port-lint: source executor.rs
package io.github.kotlinmania.futures.macro.executor

import io.github.kotlinmania.procmacro2.Span
import io.github.kotlinmania.procmacro2.TokenStream
import io.github.kotlinmania.quote.ToTokens
import io.github.kotlinmania.quote.quote
import io.github.kotlinmania.quote.quoteSpanned
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.syn.Error
import io.github.kotlinmania.syn.ItemFn
import io.github.kotlinmania.syn.Stmt
import io.github.kotlinmania.syn.parse2
import io.github.kotlinmania.syn.parseMacroInput

public fun test(args: TokenStream, item: TokenStream): TokenStream {
    if (!args.isEmpty()) {
        return Error.newSpanned(TokenStream.from(args), "invalid argument").toCompileError().into()
    }
    val input = parseMacroInput(((item as Any?) as ItemFn))
    if (input.sig.asyncness.take() == null) {
        return Error.newSpanned(input.sig.fnToken, "Only async functions are supported").toCompileError().into()
    }
    // If type mismatch occurs, the current rustc points to the last statement.
    val (lastStmtStartSpan, lastStmtEndSpan) = run {
        val lastStmt = ArrayDeque(listOfNotNull((input.block.stmts.last()?.let(ToTokens::intoTokenStream) ?: TokenStream.default())))
        // `Span` on stable Rust has a limitation that only points to the first
        // token, not the whole tokens. We can work around this limitation by
        // using the first/last span of the tokens like
        // `syn.Error.newSpanned` does.
        val start = (lastStmt.removeFirstOrNull()?.let({ t -> t.span() }) ?: Span.callSite())
        val end = (lastStmt.last()?.let({ t -> t.span() }) ?: start)
        Pair(start, end)
    }
    val path = quoteSpanned(lastStmtStartSpan, ":: futures_test :: __private")
    val body = input.block
    input.block.stmts = Vec.from(listOf(Stmt.Expr(parse2(quoteSpanned(lastStmtEndSpan, "`#`path :: block_on (async `#`body )", "path" to path, "body" to body)).unwrap(), null)))
    val gen = quote("`#`[:: core :: prelude :: v1 :: test ] `#`input", "input" to input)
    return gen.into()
}
