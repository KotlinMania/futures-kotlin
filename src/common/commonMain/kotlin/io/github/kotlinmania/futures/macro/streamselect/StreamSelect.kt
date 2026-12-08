// port-lint: source stream_select.rs
package io.github.kotlinmania.futures.macro.streamselect

import io.github.kotlinmania.procmacro2.TokenStream
import io.github.kotlinmania.quote.ToTokens
import io.github.kotlinmania.quote.formatIdent
import io.github.kotlinmania.quote.quote
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.syn.Error
import io.github.kotlinmania.syn.Expr
import io.github.kotlinmania.syn.Index
import io.github.kotlinmania.syn.Parser
import io.github.kotlinmania.syn.Punctuated
import io.github.kotlinmania.syn.token.Token

/**
 * The `streamSelect` macro.
 */
public fun streamSelect(input: TokenStream): Result<TokenStream, Error> {
    val args = when (val tryResult = Punctuated::parseTerminated.parse2(input)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err<TokenStream, Error>(tryResult.errValue()) }
    if (args.len() < 2) {
        return Result.Ok<TokenStream, Error>(quote("compile_error ! (\"stream select macro needs at least two arguments.\" )"))
    }
    val genericIdents = Vec.from((0 until args.len()).map({ i -> formatIdent("_{}", i) }).toList())
    val fieldIdents = Vec.from((0 until args.len()).map({ i -> formatIdent("__{}", i) }).toList())
    val fieldIdents2 = Vec.from((0 until args.len()).map({ i -> formatIdent("___{}", i) }).toList())
    val fieldIndices = Vec.from((0 until args.len()).map({ Index.from(it) }).toList())
    val args1 = args.iter().map({ e -> e.toTokenStream() })
    return Result.Ok<TokenStream, Error>(quote("{ `#`[derive (Debug ) ] struct StreamSelect <`#`genericIdents ,*> (Option <`#`genericIdents > ,* ) ; enum StreamEnum <`#`genericIdents ,*> { `#`genericIdents (`#`genericIdents ) ,*, None ,  } impl < ITEM , `#`genericIdents ,*> __futures_crate :: stream :: Stream for StreamEnum <`#`genericIdents ,*> where `#`genericIdents : __futures_crate :: stream :: Stream < Item = ITEM > + :: std :: marker :: Unpin , { type Item = ITEM ; fn poll_next (mut self : :: std :: pin :: Pin <& mut Self >, cx : & mut __futures_crate :: task :: Context <'_ > ) -> __futures_crate :: task :: Poll < Option < Self :: Item >> { match self . get_mut () { Self ::`#`genericIdents (`#`genericIdents ) => :: std :: pin :: Pin :: new (`#`genericIdents ) . poll_next (cx ) ,*, Self :: None => panic ! (\"StreamEnum::None should never be polled!\" ) ,  }  }  } impl < ITEM , `#`genericIdents ,*> __futures_crate :: stream :: Stream for StreamSelect <`#`genericIdents ,*> where `#`genericIdents : __futures_crate :: stream :: Stream < Item = ITEM > + :: std :: marker :: Unpin , { type Item = ITEM ; fn poll_next (mut self : :: std :: pin :: Pin <& mut Self >, cx : & mut __futures_crate :: task :: Context <'_ > ) -> __futures_crate :: task :: Poll < Option < Self :: Item >> { let Self (ref mut `#`fieldIdents ,* ) = self . get_mut () ; let mut `#`fieldIdents2 = false ; let mut any_pending = false ; { let mut stream_array = [`#`fieldIdents . as_mut () . map (| f | StreamEnum ::`#`genericIdents (f ) ) . unwrap_or (StreamEnum :: None ) ,* ] ; __futures_crate :: async_await :: shuffle (& mut stream_array ) ; for mut s in stream_array { if let StreamEnum :: None = s { continue ;  } else { match __futures_crate :: stream :: Stream :: poll_next (:: std :: pin :: Pin :: new (& mut s ) , cx ) { r @ __futures_crate :: task :: Poll :: Ready (Some (_ ) ) => { return r ;  } , __futures_crate :: task :: Poll :: Pending => { any_pending = true ;  } , __futures_crate :: task :: Poll :: Ready (None ) => { match s { StreamEnum ::`#`genericIdents (_ ) => { `#`fieldIdents2 = true ;  } ,*, StreamEnum :: None => panic ! (\"StreamEnum::None should never be polled!\" ) ,  }  } ,  }  }  }  } if `#`fieldIdents2 { *`#`fieldIdents = None ;  } if any_pending { __futures_crate :: task :: Poll :: Pending  } else { __futures_crate :: task :: Poll :: Ready (None )  }  } fn size_hint (& self ) -> (usize , Option < usize > ) { let mut s = (0 , Some (0 ) ) ; if let Some (new_hint ) = self .`#`fieldIndices . as_ref () . map (| s | s . size_hint () ) { s . 0 += new_hint . 0 ; s . 1 = s . 1 . and_then (| a | new_hint . 1 . map (| b | a + b ) ) ;  } s  }  } StreamSelect (Some (`#`args1 ) ,* )  }", "genericIdents" to genericIdents, "fieldIdents" to fieldIdents, "fieldIdents2" to fieldIdents2, "fieldIndices" to fieldIndices, "args1" to args1))
}
