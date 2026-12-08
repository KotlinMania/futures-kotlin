package io.github.kotlinmania.futures.channel.mpsc

// The `isOpen` flag is stored in the left-most bit of `Inner.state`
public val OPEN_MASK: Int = Int.MAX_VALUE - ((UInt.MAX_VALUE shr 1).toInt())

// When a new channel is created, it is created in the open state with no
// pending messages.
public val INIT_STATE: Int = OPEN_MASK

// The maximum number of messages that a channel can track is `Int.MAX >> 1`
public val MAX_CAPACITY: Int = (OPEN_MASK).inv()

// The maximum requested buffer size must be less than the maximum capacity of
// a channel. This is because each sender gets a guaranteed slot.
public val MAX_BUFFER: Int = MAX_CAPACITY shr 1
