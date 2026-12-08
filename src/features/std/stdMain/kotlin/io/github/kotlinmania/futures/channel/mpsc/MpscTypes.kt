package io.github.kotlinmania.futures.channel.mpsc

public interface AssertKinds

public sealed class SendErrorKind {
    public data object Full : SendErrorKind()
    public data object Disconnected : SendErrorKind()

    public fun rustEquals(other: SendErrorKind): Boolean = this == other

    private fun kmDiscriminant(): Int =
        when (this) {
        Full -> 0
        Disconnected -> 1
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()
}
