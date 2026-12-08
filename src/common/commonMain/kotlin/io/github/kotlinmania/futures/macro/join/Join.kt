// port-lint: source join.rs
package io.github.kotlinmania.futures.macro.join

import io.github.kotlinmania.procmacro2.Span
import io.github.kotlinmania.procmacro2.TokenStream
import io.github.kotlinmania.quote.formatIdent
import io.github.kotlinmania.quote.quote
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.alloc.vec.withCapacity
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.syn.Expr
import io.github.kotlinmania.syn.Ident
import io.github.kotlinmania.syn.Parse
import io.github.kotlinmania.syn.ParseStream
import io.github.kotlinmania.syn.parse
import io.github.kotlinmania.syn.parseMacroInput
import io.github.kotlinmania.syn.token.Token
import io.github.kotlinmania.procmacro2.TokenStream as TokenStream2

// The futures-rs `join` macro implementation.

public open class Join internal constructor(
    futExprsCtorArg: Vec<Expr, Global>,
) : Parse<Join> {
    public var futExprs: Vec<Expr, Global> = futExprsCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            futExprs: Vec<Expr, Global>,
        ): Join = Join(
            futExprsCtorArg = futExprs,
        )

        public fun default(): Join = Join(Vec.new())

        public fun parse(input: ParseStream): io.github.kotlinmania.syn.Result<Join> {
            val join = Join.default()
            while (!input.isEmpty()) {
                join.futExprs.push(when (val tryResult = input.parse(Expr::parse)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
                if (!input.isEmpty()) {
                    when (val tryResult = input.parse(Comma::parse)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                }
            }
            return Result.Ok(join)
        }
    }
}

internal fun bindFutures(futExprs: Vec<Expr, Global>, span: Span): Pair<Vec<TokenStream2, Global>, Vec<Ident, Global>> {
    val futureLetBindings = Vec.withCapacity(futExprs.len())
    val futureNames =
        futExprs.mapIndexed { index, item -> Pair(index, item) }.map({ (i, expr) ->
            val name = formatIdent("_fut{}", i, span = span)
            futureLetBindings.push(quote("let mut `#`name = __futures_crate :: future :: maybe_done (`#`expr ) ; let mut `#`name = unsafe { __futures_crate :: Pin :: new_unchecked (& mut `#`name )  } ;", "name" to name, "expr" to expr))
            name
        }).collect()
    return Pair(futureLetBindings, futureNames)
}

/**
 * The `join` macro.
 */
public fun join(input: TokenStream): TokenStream {
    val parsed = parseMacroInput(((input as Any?) as Join))
    // should be defSite, but that's unstable
    val span = Span.callSite()
    val (futureLetBindings, futureNames) = bindFutures(parsed.futExprs, span)
    val pollFutures =
        futureNames.map({ fut ->
            quote("__all_done &= __futures_crate :: future :: Future :: poll (`#`fut . as_mut () , __cx ) . is_ready () ;", "fut" to fut)
        })
    val takeOutputs =
        futureNames.map({ fut ->
            quote("`#`fut . as_mut () . take_output () . unwrap () ,", "fut" to fut)
        })
    return TokenStream.from(quote("{ `#`futureLetBindings __futures_crate :: future :: poll_fn (move | __cx : & mut __futures_crate :: task :: Context <'_ >| { let mut __all_done = true ; `#`pollFutures if __all_done { __futures_crate :: task :: Poll :: Ready ((`#`takeOutputs ) )  } else { __futures_crate :: task :: Poll :: Pending  }  } ) . await  }", "futureLetBindings" to futureLetBindings, "pollFutures" to pollFutures, "takeOutputs" to takeOutputs))
}

/**
 * The `tryJoin` macro.
 */
public fun tryJoin(input: TokenStream): TokenStream {
    val parsed = parseMacroInput(((input as Any?) as Join))
    // should be defSite, but that's unstable
    val span = Span.callSite()
    val (futureLetBindings, futureNames) = bindFutures(parsed.futExprs, span)
    val pollFutures =
        futureNames.map({ fut ->
            quote("if __futures_crate :: future :: Future :: poll (`#`fut . as_mut () , __cx ) . is_pending () { __all_done = false ;  } else if `#`fut . as_mut () . output_mut () . unwrap () . is_err () { `#`[allow (unreachable_code ) ] return __futures_crate :: task :: Poll :: Ready (__futures_crate :: Err (`#`fut . as_mut () . take_output () . unwrap () . err () . unwrap () ) ) ;  }", "fut" to fut)
        })
    val takeOutputs =
        futureNames.map({ fut ->
            quote("`#`[allow (unreachable_code ) ] `#`fut . as_mut () . take_output () . unwrap () . ok () . unwrap () ,", "fut" to fut)
        })
    return TokenStream.from(quote("{ `#`futureLetBindings `#`[allow (clippy :: diverging_sub_expression ) ] __futures_crate :: future :: poll_fn (move | __cx : & mut __futures_crate :: task :: Context <'_ >| { let mut __all_done = true ; `#`pollFutures if __all_done { __futures_crate :: task :: Poll :: Ready (__futures_crate :: Ok ((`#`takeOutputs ) ) )  } else { __futures_crate :: task :: Poll :: Pending  }  } ) . await  }", "futureLetBindings" to futureLetBindings, "pollFutures" to pollFutures, "takeOutputs" to takeOutputs))
}
