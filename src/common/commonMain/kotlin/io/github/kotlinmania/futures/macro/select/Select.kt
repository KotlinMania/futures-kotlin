// port-lint: source select.rs
package io.github.kotlinmania.futures.macro.select

import io.github.kotlinmania.procmacro2.Span
import io.github.kotlinmania.procmacro2.TokenStream
import io.github.kotlinmania.quote.formatIdent
import io.github.kotlinmania.quote.quote
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.alloc.vec.withCapacity
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.syn.Expr
import io.github.kotlinmania.syn.Ident
import io.github.kotlinmania.syn.ItemEnum
import io.github.kotlinmania.syn.Parse
import io.github.kotlinmania.syn.ParseQuote
import io.github.kotlinmania.syn.ParseStream
import io.github.kotlinmania.syn.Pat
import io.github.kotlinmania.syn.parse
import io.github.kotlinmania.syn.parseMacroInput
import io.github.kotlinmania.syn.token.Token

// The futures-rs `select` macro implementation.

public open class Select internal constructor(
    // span of `complete`, then expression after `-> ...`
    public var complete: Expr?,
    public var default: Expr?,
    normalFutExprsCtorArg: Vec<Expr, Global>,
    normalFutHandlersCtorArg: Vec<Pair<Pat, Expr>, Global>,
) : Parse<Select> {
    public var normalFutExprs: Vec<Expr, Global> = normalFutExprsCtorArg
        internal set

    public var normalFutHandlers: Vec<Pair<Pat, Expr>, Global> = normalFutHandlersCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            complete: Expr?,
            default: Expr?,
            normalFutExprs: Vec<Expr, Global>,
            normalFutHandlers: Vec<Pair<Pat, Expr>, Global>,
        ): Select = Select(
            complete = complete,
            default = default,
            normalFutExprsCtorArg = normalFutExprs,
            normalFutHandlersCtorArg = normalFutHandlers,
        )

        public fun parse(input: ParseStream): io.github.kotlinmania.syn.Result<Select> {
            val select = Select(complete = null, default = null, normalFutExprs = Vec.new<Expr>(), normalFutHandlers = Vec.new<Pair<Pat, Expr>>())
            while (!input.isEmpty()) {
                val caseKind =
                    if (input.peek(complete)) {
                        // `complete`
                        if (select.complete != null) {
                            return Result.Err(input.error("multiple `complete` cases found, only one allowed"))
                        }
                        when (val tryResult = input.parse(Complete::parse)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                        CaseKind.Complete
                    } else if (input.peek(Default)) {
                        // `default`
                        if (select.default != null) {
                            return Result.Err(input.error("multiple `default` cases found, only one allowed"))
                        }
                        when (val tryResult = input.parse(Ident::parse)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                        CaseKind.Default
                    } else {
                        // `<pat> = <expr>`
                        val pat = when (val tryResult = Pat.parseMultiWithLeadingVert(input)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                        when (val tryResult = input.parse(Eq::parse)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                        val expr = when (val tryResult = input.parse()) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                        CaseKind.Normal(pat, expr)
                    }
                // `-> <expr>`
                when (val tryResult = input.parse(FatArrow::parse)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                val expr1 = when (val tryResult = Expr.parseWithEarlierBoundaryRule(input)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                // Commas after the expression are only optional if it's a `Block`
                // or it is the last branch in the `when`.
                val isBlock =
                    when (expr1) {
                        is Expr.Block -> true
                        else -> false
                    }
                if (isBlock || input.isEmpty()) {
                    when (val tryResult = (if (input.peek(Comma)) input.parse(Comma::parse) else Result.Ok(null))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                } else {
                    when (val tryResult = input.parse(Comma::parse)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                }
                when (caseKind) {
                    CaseKind.Complete -> select.complete = expr1
                    CaseKind.Default -> select.default = expr1
                    is CaseKind.Normal -> {
                        val (pat1, futExpr) = caseKind
                        select.normalFutExprs.push(futExpr)
                        select.normalFutHandlers.push(Pair(pat1, expr1))
                    }
                }
            }
            return Result.Ok(select)
        }
    }
}

public sealed class CaseKind {
    public data object Complete : CaseKind()
    public data object Default : CaseKind()
    public data class Normal(public var field0: Pat, public var field1: Expr) : CaseKind()
}

// Enum over all the cases in which the `select` waiting has completed and the result
// can be processed.
//
// `sealed class __PrivResult<_1, _2, ...> ( _1(_1), _2(_2), ..., Complete )`
internal fun declareResultEnum(resultIdent: Ident, variants: Int, complete: Boolean, span: Span): Pair<Vec<Ident, Global>, ItemEnum> {
    // "_0", "_1", "_2"
    val variantNames: Vec<Ident, Global> = Vec.from((0 until variants).map({ num -> formatIdent("_{}", num, span = span) }).toList())
    val typeParameters = variantNames
    val variants1 = variantNames
    val completeVariant =
        if (complete) {
            quote("Complete")
        } else {
            null
        }
    val enumItem = parseQuote("enum `#`resultIdent <`#`typeParameters , > { `#`variants1 (`#`typeParameters ) , `#`completeVariant  }", "resultIdent" to resultIdent, "typeParameters" to typeParameters, "variants1" to variants1, "completeVariant" to completeVariant)
    return Pair(variantNames, enumItem)
}

/**
 * The `select` macro.
 */
public fun select(input: TokenStream): TokenStream = selectInner(input, true)

/**
 * The `selectBiased` macro.
 */
public fun selectBiased(input: TokenStream): TokenStream = selectInner(input, false)

internal fun selectInner(input: TokenStream, random: Boolean): TokenStream {
    val parsed = parseMacroInput(((input as Any?) as Select))
    // should be defSite, but that's unstable
    val span = Span.callSite()
    val enumIdent = Ident.new("__PrivResult", span)
    val (variantNames, enumItem) = declareResultEnum(enumIdent.clone(), parsed.normalFutExprs.len(), parsed.complete != null, span)
    // bind non-`Ident` future exprs w/ `val`
    val futureLetBindings = Vec.withCapacity(parsed.normalFutExprs.len())
    val boundFutureNames =
        (parsed.normalFutExprs.intoIter().zip(variantNames)).map({ (expr, variantName) ->
            when (expr) {
                is Expr.Path -> {
                    val (path) = expr
                    // Don't bind futures that are already a path.
                    // This prevents creating redundant stack space
                    // for them.
                    // Passing Futures by path requires those Futures to implement Unpin.
                    // We check for this condition here in order to be able to
                    // safely use Pin.newUnchecked(#path) later on.
                    futureLetBindings.push(quote("__futures_crate :: async_await :: assert_fused_future (&`#`path ) ; __futures_crate :: async_await :: assert_unpin (&`#`path ) ;", "path" to path))
                    path
                }
                else -> {
                    // Bind and pin the resulting Future on the stack. This is
                    // necessary to support direct select calls on !Unpin
                    // Futures. The Future is not explicitly pinned here with
                    // a Pin call, but assumed as pinned. The actual Pin is
                    // created inside the poll() function below to defer the
                    // creation of the temporary pointer, which would otherwise
                    // increase the size of the generated Future.
                    // Safety: This is safe since the scope of the Future
                    // is totally constraint to the scope of the select
                    // expression, and the Future can't get moved inside it
                    // (it is shadowed).
                    futureLetBindings.push(quote("let mut `#`variantName = `#`expr ;", "variantName" to variantName, "expr" to expr))
                    parseQuote("`#`variantName", "variantName" to variantName)
                }
            }
        }).collect()
    // For each future, make an `dynamic FnMut(Context<>) -> Option<Poll<__PrivResult<... >>`
    // to use for polling that individual future. These will then be put in an array.
    val pollFunctions =
        (boundFutureNames.iter().zip(variantNames)).map({ (boundFutureName, variantName) ->
            // Below we lazily create the Pin on the Future below.
            // This is done in order to avoid allocating memory in the generator
            // for the Pin variable.
            // Safety: This is safe because one of the following condition applies:
            // 1. The Future is passed by the caller by name, and we assert that
            // it implements Unpin.
            // 2. The Future is created in scope of the select function and will
            // not be moved for the duration of it. It is thereby stack-pinned
            quote("let mut `#`variantName = | __cx : & mut __futures_crate :: task :: Context <'_ >| { let mut `#`boundFutureName = unsafe { __futures_crate :: Pin :: new_unchecked (& mut `#`boundFutureName )  } ; if __futures_crate :: future :: FusedFuture :: is_terminated (&`#`boundFutureName ) { __futures_crate :: None  } else { __futures_crate :: Some (__futures_crate :: future :: FutureExt :: poll_unpin (& mut `#`boundFutureName , __cx , ) . map (`#`enumIdent ::`#`variantName ) )  }  } ; let `#`variantName : & mut dyn FnMut (& mut __futures_crate :: task :: Context <'_ > ) -> __futures_crate :: Option < __futures_crate :: task :: Poll < _ >> = & mut `#`variantName ;", "variantName" to variantName, "boundFutureName" to boundFutureName, "enumIdent" to enumIdent)
        })
    val nonePolled =
        if (parsed.complete != null) {
            quote("__futures_crate :: task :: Poll :: Ready (`#`enumIdent :: Complete )", "enumIdent" to enumIdent)
        } else {
            quote("panic ! (\"all futures in select! were completed,\\\n                    but no `complete =>` handler was provided\" )")
        }
    val branches =
        (parsed.normalFutHandlers.intoIter().zip(variantNames)).map({ (tuple0, variantName) ->
            val (pat, expr) = tuple0
            quote("`#`enumIdent ::`#`variantName (`#`pat ) => `#`expr ,", "enumIdent" to enumIdent, "variantName" to variantName, "pat" to pat, "expr" to expr)
        })
    val branches1 = quote("`#`branches", "branches" to branches)
    val completeBranch =
        parsed.complete.map({ completeExpr ->
            quote("`#`enumIdent :: Complete => { `#`completeExpr  } ,", "enumIdent" to enumIdent, "completeExpr" to completeExpr)
        })
    val branches2 = quote("`#`branches1 `#`completeBranch", "branches1" to branches1, "completeBranch" to completeBranch)
    val awaitSelectFut =
        if (parsed.default != null) {
            // For select with default this returns the Poll result
            quote("__poll_fn (& mut __futures_crate :: task :: Context :: from_waker (__futures_crate :: task :: noop_waker_ref () ) )")
        } else {
            quote("__futures_crate :: future :: poll_fn (__poll_fn ) . await")
        }
    val executeResultExpr =
        when (val matchVal = parsed.default) {
            null -> {
                quote("match __select_result { `#`branches2  }", "branches2" to branches2)
            }
            else -> {
                val defaultExpr = matchVal
                // For select with default __select_result is a Poll, otherwise not
                quote("match __select_result { __futures_crate :: task :: Poll :: Ready (result ) => match result { `#`branches2  } , _ => `#`defaultExpr  }", "branches2" to branches2, "defaultExpr" to defaultExpr)
            }
        }
    val shuffle =
        if (random) {
            quote("__futures_crate :: async_await :: shuffle (& mut __select_arr ) ;")
        } else {
            quote("")
        }
    return TokenStream.from(quote("{ `#`enumItem let __select_result = { `#`futureLetBindings let mut __poll_fn = | __cx : & mut __futures_crate :: task :: Context <'_ >| { let mut __any_polled = false ; `#`pollFunctions let mut __select_arr = [`#`variantNames ,* ] ; `#`shuffle for poller in & mut __select_arr { let poller : & mut & mut dyn FnMut (& mut __futures_crate :: task :: Context <'_ > ) -> __futures_crate :: Option < __futures_crate :: task :: Poll < _ >> = poller ; match poller (__cx ) { __futures_crate :: Some (x @ __futures_crate :: task :: Poll :: Ready (_ ) ) => return x , __futures_crate :: Some (__futures_crate :: task :: Poll :: Pending ) => { __any_polled = true ;  } __futures_crate :: None => {  }  }  } if ! __any_polled { `#`nonePolled  } else { __futures_crate :: task :: Poll :: Pending  }  } ; `#`awaitSelectFut  } ; `#`executeResultExpr  }", "enumItem" to enumItem, "futureLetBindings" to futureLetBindings, "pollFunctions" to pollFunctions, "variantNames" to variantNames, "shuffle" to shuffle, "nonePolled" to nonePolled, "awaitSelectFut" to awaitSelectFut, "executeResultExpr" to executeResultExpr))
}
