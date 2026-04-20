/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet.ice.client

import com.datiip.rt.functor.outlet.ice.chanel.ChannelPrx
import com.datiip.rt.functor.outlet.ice.chanel.Message
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.util.HashMap

/**
 * created by Xiao Zeng on 2020/4/15
 */
class ClientHelper private constructor(prxAddress: String, rspPrxAddr: String) {
    private var channelProxy: ChannelPrx? = null
    private var rspProxy: ChannelPrx? = null
    private var logger: Logger = LoggerFactory.getLogger(ClientHelper::class.java)

    companion object {
        private val clientHelperMap: MutableMap<String, ClientHelper> = HashMap()

        fun getClient(prxAddress: String, rspPrxAddr: String = ""): ClientHelper {
            var clientHelper = clientHelperMap[prxAddress]
            if (clientHelper == null) {
                clientHelper = ClientHelper(prxAddress, rspPrxAddr)
                clientHelperMap[prxAddress] = clientHelper
            }
            return clientHelper
        }

        fun close() {
            clientHelperMap.forEach {
                it.value.destroy()
            }
        }
    }

    init {
        channelProxy = ChannelPrx(prxAddress)
        rspProxy = if (rspPrxAddr.isNotEmpty()) ChannelPrx(rspPrxAddr) else null
        logger.info("Ice communication is running in local stub mode, address=$prxAddress")
    }

    fun call(msg: Message): Message {
        return channelProxy!!.call(msg, rspProxy)
    }

    fun cast(msg: Message) {
        channelProxy!!.cast(msg, rspProxy)
    }

    fun begin_call(msg: Message) {
        channelProxy!!.begin_call(msg, rspProxy)
    }

    fun begin_cast(msg: Message) {
        channelProxy!!.begin_cast(msg, rspProxy)
    }

    fun callAsync(msg: Message, cb: AsyncCallCallback): Boolean {
        return channelProxy!!.call_async(cb, msg, rspProxy)
    }

    fun castAsync(msg: Message, cb: AsyncCastCallback): Boolean {
        return channelProxy!!.cast_async(cb, msg, rspProxy)
    }

    fun destroy() {
        logger.info("Ice local stub client destroyed")
    }
}
