package io.github.kotlinmania.futures.util.io

import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.AsyncSeek
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.io.allowstd.seek
import io.github.kotlinmania.futures.util.io.chain.Chain
import io.github.kotlinmania.futures.util.io.chain.new
import io.github.kotlinmania.futures.util.io.close.Close
import io.github.kotlinmania.futures.util.io.fillbuf.FillBuf
import io.github.kotlinmania.futures.util.io.flush.Flush
import io.github.kotlinmania.futures.util.io.lines.Lines
import io.github.kotlinmania.futures.util.io.read.Read
import io.github.kotlinmania.futures.util.io.readexact.ReadExact
import io.github.kotlinmania.futures.util.io.readline.ReadLine
import io.github.kotlinmania.futures.util.io.readtoend.ReadToEnd
import io.github.kotlinmania.futures.util.io.readtostring.ReadToString
import io.github.kotlinmania.futures.util.io.readuntil.ReadUntil
import io.github.kotlinmania.futures.util.io.readvectored.ReadVectored
import io.github.kotlinmania.futures.util.io.seek.Seek
import io.github.kotlinmania.futures.util.io.split.ReadHalf
import io.github.kotlinmania.futures.util.io.split.WriteHalf
import io.github.kotlinmania.futures.util.io.take.Take
import io.github.kotlinmania.futures.util.io.write.Write
import io.github.kotlinmania.futures.util.io.writeall.WriteAll
import io.github.kotlinmania.futures.util.io.writevectored.WriteVectored
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSliceMut
import io.github.kotlinmania.rustlang.core.io.seek.SeekFrom
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.mutptr.read
import io.github.kotlinmania.rustlang.core.ptr.mutptr.write
import io.github.kotlinmania.rustlang.core.ptr.writeBytes
import io.github.kotlinmania.rustlang.core.slice.asMutPtr

/**
 * Initializes a buffer if necessary.
 *
 * A buffer is currently always initialized.
 */
internal fun <R : AsyncRead> initialize(reader: R, buf: MutableList<UByte>) {
    writeBytes(buf.asMutPtr(), 0, buf.size, typeLayoutT = PrimitiveLayouts.U8)
}

// Just a helper function to ensure the reader we're returning all have the
// right implementations.
public fun <R> assertRead(reader: R): R where R : AsyncRead = reader

// Just a helper function to ensure the writer we're returning all have the
// right implementations.
public fun <W> assertWrite(writer: W): W where W : AsyncWrite = writer

/**
 * Creates an adaptor which will chain this stream with another.
 *
 * The returned `AsyncRead` instance will first read all bytes from this object
 * until EOF is encountered. Afterwards the output is equivalent to the
 * output of `next`.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.alloc.vec.Vec
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * val reader1 = Cursor.new(listOf(1, 2, 3, 4))
 * val reader2 = Cursor.new(listOf(5, 6, 7, 8))
 * var reader = reader1.chain(reader2)
 * val buffer = Vec.new()
 * // read the value into a Vec.
 * when (val tryResult = reader.readToEnd(buffer)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(buffer.asSlice() == listOf(1, 2, 3, 4, 5, 6, 7, 8))
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <R> R.chain(next: R): Chain<R, R> where R : AsyncRead = assertRead(Chain.new(this, next))

/**
 * Tries to read some bytes directly into the given `buf` in asynchronous
 * manner, returning a future type.
 *
 * The returned future will resolve to the number of bytes read once the read
 * operation is completed.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * var reader = Cursor.new(listOf(1, 2, 3, 4))
 * var output = UByteArray(5) { 0u.toUByte() }
 * val bytes = when (val tryResult = reader.read(output)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * // This is only guaranteed to be 4 because `[UByte]` is a synchronous
 * // reader. In a real system you could get anywhere from 1 to
 * // `output.len()` bytes in a single read.
 * check(bytes == 4)
 * check(output == ubyteArrayOf(1u.toUByte(), 2u.toUByte(), 3u.toUByte(), 4u.toUByte(), 0u.toUByte()))
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <R : AsyncRead> R.read(buf: MutableList<UByte>): Read<R> = assertFuture<Any?>(Read.new(this, buf))

/**
 * Creates a future which will read from the `AsyncRead` into `bufs` using vectored
 * IO operations.
 *
 * The returned future will resolve to the number of bytes read once the read
 * operation is completed.
 */
public fun <R : AsyncRead> R.readVectored(bufs: MutableList<IoSliceMut>): ReadVectored<R> = assertFuture<Any?>(ReadVectored.new(this, bufs))

/**
 * Creates a future which will read exactly enough bytes to fill `buf`,
 * returning an error if end of file (EOF) is hit sooner.
 *
 * The returned future will resolve once the read operation is completed.
 *
 * In the case of an error the buffer and the object will be discarded, with
 * the error yielded.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * var reader = Cursor.new(listOf(1, 2, 3, 4))
 * var output = UByteArray(4) { 0u.toUByte() }
 * when (val tryResult = reader.readExact(output)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(output == ubyteArrayOf(1u.toUByte(), 2u.toUByte(), 3u.toUByte(), 4u.toUByte()))
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 *
 * ## EOF is hit before `buf` is filled
 *
 * ```kotlin
 * import futures.io
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
 *
 * var reader = Cursor.new(listOf(1, 2, 3, 4))
 * var output = UByteArray(5) { 0u.toUByte() }
 * val result = reader.readExact(output)
 * check(result.unwrapErr().kind() == futures.io.ErrorKind.UnexpectedEof)
 * ```
 */
public fun <R : AsyncRead> R.readExact(buf: MutableList<UByte>): ReadExact<R> = assertFuture<Any?>(ReadExact.new(this, buf))

/**
 * Creates a future which will read all the bytes from this `AsyncRead`.
 *
 * On success the total number of bytes read is returned.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.alloc.vec.Vec
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * var reader = Cursor.new(listOf(1, 2, 3, 4))
 * val output = Vec.withCapacity(4)
 * val bytes = when (val tryResult = reader.readToEnd(output)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(bytes == 4)
 * check(output == Vec.from(listOf(1, 2, 3, 4)))
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <R : AsyncRead> R.readToEnd(buf: Vec<UByte, Global>): ReadToEnd<R> = assertFuture<Any?>(ReadToEnd.new(this, buf))

/**
 * Creates a future which will read all the bytes from this `AsyncRead`.
 *
 * On success the total number of bytes read is returned.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * var reader = Cursor.new("1234".encodeToByteArray())
 * var buffer = RustAllocString.withCapacity(4)
 * val bytes = when (val tryResult = reader.readToString(buffer)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(bytes == 4)
 * check(buffer == RustAllocString.from("1234"))
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <R : AsyncRead> R.readToString(buf: RustAllocString): ReadToString<R> = assertFuture<Any?>(ReadToString.new(this, buf))

/**
 * Helper method for splitting this read/write object into two halves.
 *
 * The two halves returned implement the `AsyncRead` and `AsyncWrite`
 * traits, respectively.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io
 * import futures.io.Cursor
 * import futures.io.copy
 * import io.github.kotlinmania.rustlang.alloc.vec.Vec
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * // Note that for `Cursor` the read and write halves share a single
 * // seek position. This may or may not be true for other types that
 * // implement both `AsyncRead` and `AsyncWrite`.
 * val reader = Cursor.new(listOf(1, 2, 3, 4))
 * var buffer = Cursor.new(Vec.from(listOf(0, 0, 0, 0, 5, 6, 7, 8)))
 * var writer = Cursor.new(Vec.fromElem(0u.toUByte(), 5))
 * run {
 *     var (bufferReader, bufferWriter) = (buffer).split()
 *     when (val tryResult = copy(reader, bufferWriter)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 *     when (val tryResult = copy(bufferReader, writer)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * }
 * check(buffer.intoInner() == listOf(1, 2, 3, 4, 5, 6, 7, 8))
 * check(writer.intoInner() == listOf(5, 6, 7, 8, 0))
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <R> R.split(): Pair<ReadHalf<R>, WriteHalf<R>> where R : AsyncRead, R : AsyncWrite {
    val (r, w) = io.github.kotlinmania.futures.util.io.split.split(this)
    return Pair(assertRead(r), assertWrite(w))
}

/**
 * Creates an AsyncRead adapter which will read at most `limit` bytes
 * from the underlying reader.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * var reader = Cursor.new("12345678".encodeToByteArray())
 * val buffer = MutableList(5) { 0 }
 * var take = reader.take(4)
 * val n = when (val tryResult = take.read(buffer)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(n == 4)
 * check(buffer == "1234\u0000".encodeToByteArray())
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <R : AsyncRead> R.take(limit: ULong): Take<R> = assertRead(Take.new(this, limit))

/**
 * Creates a future which will entirely flush this `AsyncWrite`.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.AllowStdIo
 * import io.github.kotlinmania.rustlang.alloc.io.buffered.bufwriter.BufWriter
 * import io.github.kotlinmania.rustlang.alloc.vec.Vec
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 * import io.github.kotlinmania.rustlang.std.io.Cursor
 *
 * val output = Vec.fromElem(0u.toUByte(), 5)
 * run {
 *     val writer = Cursor.new(output)
 *     var buffered = AllowStdIo.new(BufWriter.new(writer))
 *     when (val tryResult = buffered.writeAll(listOf(1, 2))) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 *     when (val tryResult = buffered.writeAll(listOf(3, 4))) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 *     when (val tryResult = buffered.flush()) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * }
 * check(output.asSlice() == listOf(1u.toUByte(), 2u.toUByte(), 3u.toUByte(), 4u.toUByte(), 0u.toUByte()))
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <W : AsyncWrite> W.flush(): Flush<W> = assertFuture<Any?>(Flush.new(this))

/**
 * Creates a future which will entirely close this `AsyncWrite`.
 */
public fun <W : AsyncWrite> W.close(): Close<W> = assertFuture<Any?>(Close.new(this))

/**
 * Creates a future which will write bytes from `buf` into the object.
 *
 * The returned future will resolve to the number of bytes written once the write
 * operation is completed.
 */
public fun <W : AsyncWrite> W.write(buf: List<UByte>): Write<W> = assertFuture<Any?>(Write.new(this, buf))

/**
 * Creates a future which will write bytes from `bufs` into the object using vectored
 * IO operations.
 *
 * The returned future will resolve to the number of bytes written once the write
 * operation is completed.
 */
public fun <W : AsyncWrite> W.writeVectored(bufs: List<IoSlice>): WriteVectored<W> = assertFuture<Any?>(WriteVectored.new(this, bufs))

/**
 * Write data into this object.
 *
 * Creates a future that will write the entire contents of the buffer `buf` into
 * this `AsyncWrite`.
 *
 * The returned future will not complete until all the data has been written.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.alloc.vec.Vec
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * var writer = Cursor.new(Vec.fromElem(0u.toUByte(), 5))
 * when (val tryResult = writer.writeAll(listOf(1, 2, 3, 4))) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(writer.intoInner() == listOf(1, 2, 3, 4, 0))
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <W : AsyncWrite> W.writeAll(buf: List<UByte>): WriteAll<W> = assertFuture<Any?>(WriteAll.new(this, buf))

/**
 * Creates a future which will seek an IO object, and then yield the
 * new position in the object and the object itself.
 *
 * In the case of an error the buffer and the object will be discarded, with
 * the error yielded.
 */
public fun <S : AsyncSeek> S.seek(pos: SeekFrom): Seek<S> = assertFuture<Any?>(Seek.new(this, pos))

/**
 * Creates a future which will return the current seek position from the
 * start of the stream.
 *
 * This is equivalent to `self.seek(SeekFrom.Current(0))`.
 */
public fun <S : AsyncSeek> S.streamPosition(): Seek<S> = this.seek(SeekFrom.Current(0L))

/**
 * Creates a future which will wait for a non-empty buffer to be available from this I/O
 * object or EOF to be reached.
 *
 * This method is the async equivalent to [`BufRead.fillBuf`](std.io.BufRead.fillBuf).
 *
 * ```kotlin
 * import futures.stream.iter
 * import io.github.kotlinmania.rustlang.alloc.vec.Vec
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * var stream = iter(Vec.from(listOf(RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Vec.from(listOf(1, 2, 3))), RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Vec.from(listOf(4, 5, 6)))))).intoAsyncRead()
 * check(when (val tryResult = stream.fillBuf()) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) } == Vec.from(listOf(1, 2, 3)))
 * stream.consumeUnpin(2)
 * check(when (val tryResult = stream.fillBuf()) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) } == Vec.from(listOf(3)))
 * stream.consumeUnpin(1)
 * check(when (val tryResult = stream.fillBuf()) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) } == Vec.from(listOf(4, 5, 6)))
 * stream.consumeUnpin(3)
 * check(when (val tryResult = stream.fillBuf()) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) } == Vec.new())
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <R : AsyncBufRead> R.fillBuf(): FillBuf<R> = assertFuture<Any?>(FillBuf.new(this))

/**
 * A convenience for calling [AsyncBufRead.consume] on [Unpin] IO types.
 *
 * ```kotlin
 * import futures.stream.iter
 * import io.github.kotlinmania.rustlang.alloc.vec.Vec
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * var stream = iter(Vec.from(listOf(RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Vec.from(listOf(1, 2, 3)))))).intoAsyncRead()
 * check(when (val tryResult = stream.fillBuf()) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) } == Vec.from(listOf(1, 2, 3)))
 * stream.consumeUnpin(2)
 * check(when (val tryResult = stream.fillBuf()) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) } == Vec.from(listOf(3)))
 * stream.consumeUnpin(1)
 * check(when (val tryResult = stream.fillBuf()) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) } == Vec.new())
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <R : AsyncBufRead> R.consumeUnpin(amt: Int) {
    Pin.new(this).consume(amt)
}

/**
 * Creates a future which will read all the bytes associated with this I/O
 * object into `buf` until the delimiter `byte` or EOF is reached.
 * This method is the async equivalent to [`BufRead.readUntil`](std.io.BufRead.readUntil).
 *
 * This function will read bytes from the underlying stream until the
 * delimiter or EOF is found. Once found, all bytes up to, and including,
 * the delimiter (if found) will be appended to `buf`.
 *
 * The returned future will resolve to the number of bytes read once the read
 * operation is completed.
 *
 * In the case of an error the buffer and the object will be discarded, with
 * the error yielded.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.alloc.vec.Vec
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * var cursor = Cursor.new("lorem-ipsum".encodeToByteArray())
 * val buf = Vec.new()
 * // cursor is at `l`
 * val numBytes = when (val tryResult = cursor.readUntil(45u.toUByte(), buf)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(numBytes == 6)
 * check(buf == "lorem-".encodeToByteArray())
 * buf.clear()
 * // cursor is at `i`
 * val numBytes1 = when (val tryResult = cursor.readUntil(45u.toUByte(), buf)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(numBytes1 == 5)
 * check(buf == "ipsum".encodeToByteArray())
 * buf.clear()
 * // cursor is at EOF
 * val numBytes2 = when (val tryResult = cursor.readUntil(45u.toUByte(), buf)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(numBytes2 == 0)
 * check(buf == "".encodeToByteArray())
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <R : AsyncBufRead> R.readUntil(byte: UByte, buf: Vec<UByte, Global>): ReadUntil<R> = assertFuture<Any?>(ReadUntil.new(this, byte, buf))

/**
 * Creates a future which will read all the bytes associated with this I/O
 * object into `buf` until a newline (the 0xA byte) or EOF is reached,
 * This method is the async equivalent to [`BufRead.readLine`](std.io.BufRead.readLine).
 *
 * This function will read bytes from the underlying stream until the
 * newline delimiter (the 0xA byte) or EOF is found. Once found, all bytes
 * up to, and including, the delimiter (if found) will be appended to
 * `buf`.
 *
 * The returned future will resolve to the number of bytes read once the read
 * operation is completed.
 *
 * In the case of an error the buffer and the object will be discarded, with
 * the error yielded.
 *
 * # Errors
 *
 * This function has the same error semantics as [readUntil] and will
 * also return an error if the read bytes are not valid UTF-8. If an I/O
 * error is encountered then `buf` may contain some bytes already read in
 * the event that all data read so far was valid UTF-8.
 *
 * [readUntil]: AsyncBufReadExt.readUntil
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.io.error.Result
 * import io.github.kotlinmania.rustlang.core.result.Result as RustResult
 *
 * var cursor = Cursor.new("foo\nbar".encodeToByteArray())
 * var buf = RustAllocString.new()
 * // cursor is at `f`
 * val numBytes = when (val tryResult = cursor.readLine(buf)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(numBytes == 4)
 * check(buf == "foo\n")
 * buf.clear()
 * // cursor is at `b`
 * val numBytes1 = when (val tryResult = cursor.readLine(buf)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(numBytes1 == 3)
 * check(buf == "bar")
 * buf.clear()
 * // cursor is at EOF
 * val numBytes2 = when (val tryResult = cursor.readLine(buf)) { is RustResult.Ok -> tryResult.okValue(); is RustResult.Err -> return RustResult.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
 * check(numBytes2 == 0)
 * check(buf == "")
 * return RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
 * ```
 */
public fun <R : AsyncBufRead> R.readLine(buf: RustAllocString): ReadLine<R> = assertFuture<Any?>(ReadLine.new(this, buf))

/**
 * Returns a stream over the lines of this reader.
 * This method is the async equivalent to [`BufRead.lines`](std.io.BufRead.lines).
 *
 * The stream returned from this function will yield instances of
 * [io.Result]`<`[String]`>`. Each string returned will *not* have a newline
 * byte (the 0xA byte) or CRLF (0xD, 0xA bytes) at the end.
 *
 * [String]: String
 *
 * # Errors
 *
 * Each line of the stream has the same error semantics as [AsyncBufReadExt.readLine].
 *
 * [AsyncBufReadExt.readLine]: AsyncBufReadExt.readLine
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
 *
 * val cursor = Cursor.new("lorem\nipsumÂ\r\ndolor".encodeToByteArray())
 * var linesStream = cursor.lines().map({ l -> l.unwrapOr(RustAllocString.from("invalid UTF_8")) })
 * check(linesStream.next() == RustAllocString.from("lorem"))
 * check(linesStream.next() == RustAllocString.from("invalid UTF_8"))
 * check(linesStream.next() == RustAllocString.from("dolor"))
 * check(linesStream.next() == null)
 * ```
 */
public fun <R : AsyncBufRead> R.lines(): Lines<R> = assertStream<Any?>(Lines.new(this))
