package com.datiip.rt.functor.outlet.ice.chanel

open class Message {
    var content: String? = null
    var flag: Int = 0
    var data: MessageData = MessageData()
}

class MessageData {
    var text: String? = null
}

open class ChannelPrx(private val address: String = "") {
    open fun call(msg: Message, chan: ChannelPrx?): Message = msg
    open fun cast(msg: Message, chan: ChannelPrx?) {}
    open fun begin_call(msg: Message, chan: ChannelPrx?) {}
    open fun begin_cast(msg: Message, chan: ChannelPrx?) {}
    open fun call_async(cb: AMI_Channel_call, msg: Message, chan: ChannelPrx?): Boolean {
        cb.ice_response(msg)
        return true
    }
    open fun cast_async(cb: AMI_Channel_cast, msg: Message, chan: ChannelPrx?): Boolean {
        cb.ice_response()
        return true
    }

    override fun toString(): String = address
}

object ChannelPrxHelper {
    fun uncheckedCast(obj: Any?): ChannelPrx? = obj as? ChannelPrx
}

abstract class AMI_Channel_call {
    abstract fun ice_response(__ret: Message)
    abstract fun ice_exception(ex: Exception?)
}

abstract class AMI_Channel_cast {
    abstract fun ice_response()
    abstract fun ice_exception(ex: Exception?)
}

abstract class _ChannelDisp {
    abstract fun call(msg: Message, chan: ChannelPrx?): Message
    abstract fun cast(msg: Message, chan: ChannelPrx?)
}
