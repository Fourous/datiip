/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.netty.handler

import com.datiip.rt.common.netty.protocol.ChannelRegisterMessage
import com.datiip.rt.common.netty.protocol.StateResponseMessage
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelHandlerContext
import org.apache.flink.shaded.netty4.io.netty.channel.SimpleChannelInboundHandler
import org.apache.flink.shaded.netty4.io.netty.handler.timeout.IdleState
import org.apache.flink.shaded.netty4.io.netty.handler.timeout.IdleStateEvent
import org.slf4j.LoggerFactory
import java.net.InetSocketAddress

/**
 * netty客户端，用于向flink引擎发送当前模型的通信地址信息
 *
 * created by Xiao Zeng on 2020/7/6
 */
class RegisterClientHandler(val modelID: String) : SimpleChannelInboundHandler<StateResponseMessage>() {

    private val logger = LoggerFactory.getLogger(RegisterClientHandler::class.java)

    /**
     * 读取模型返回的地址信息
     */
    override fun channelRead0(channelHandlerContext: ChannelHandlerContext, responseMessage: StateResponseMessage) {
        logger.info(responseMessage.toString())
    }

    /**
     * 模型与flink引擎服务之间的心跳维持
     */
    override fun userEventTriggered(ctx: ChannelHandlerContext, evt: Any) {
        if (evt is IdleStateEvent) {
            when (evt.state()) {
                // 当长时间没有消息发送、接收时，主动向flink引擎服务发送一条消息，目前发送的消息是地址信息
                IdleState.ALL_IDLE -> {
                    val localAddress = ctx.channel().localAddress()
                    ctx.writeAndFlush(ChannelRegisterMessage(modelID, localAddress as InetSocketAddress))
                }
                else -> {
                    logger.error("unreachable code")
                }
            }
        }
    }

    /**
     * 通信异常时关闭通道
     */
    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        ctx.close()
    }
}
