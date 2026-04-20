/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet.ice.client

import com.datiip.rt.functor.outlet.ice.chanel.ChannelPrx
import com.datiip.rt.functor.outlet.ice.chanel.Message
import com.datiip.rt.functor.outlet.ice.chanel._ChannelDisp
import org.slf4j.LoggerFactory

/**
 * created by Xiao Zeng on 2020/4/15
 */
class ClientManager : _ChannelDisp() {

    private var logger = LoggerFactory.getLogger(ClientManager::class.java)

    override fun call(msg: Message, chan: ChannelPrx?): Message {
        logger.info("ClientManager客户端接收到消息call")
        logger.info(msg.content)
        logger.info(msg.data.text)
        return msg //这里不能返回null，否则报错
    }

    override fun cast(msg: Message, chan: ChannelPrx?) {
        logger.info("ClientManager客户端接收到消息cast")
        logger.info(msg.content)
    }
}
