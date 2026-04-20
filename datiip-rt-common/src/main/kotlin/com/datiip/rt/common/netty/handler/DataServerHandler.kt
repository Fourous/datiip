/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.netty.handler

import com.datiip.rt.common.netty.protocol.StateResponseMessage
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelHandlerContext
import org.apache.flink.shaded.netty4.io.netty.channel.SimpleChannelInboundHandler
import org.slf4j.LoggerFactory

/**
 * netty服务端数据发送handler
 *
 * created by Xiao Zeng on 2020/7/6
 */
class DataServerHandler : SimpleChannelInboundHandler<StateResponseMessage>() {

    private val logger = LoggerFactory.getLogger(DataServerHandler::class.java)

    /**
     * netty消息传递由flink引擎服务发起，然后接受模型的确认信息
     */
    public override fun channelRead0(ctx: ChannelHandlerContext, msg: StateResponseMessage) {
        logger.info(msg.state.name + ":" + msg.result)
    }

    /**
     * 发生异常时关闭netty通信通道
     */
    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        ctx.close()
    }
}
