/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All right reserved.
 ******************************************************************************/

package com.datiip.rt.common.netty.handler

import com.datiip.rt.common.async.Action
import com.datiip.rt.common.async.ModelMessage
import com.datiip.rt.common.config.ApplicationConfig.JOB_IDLE_COUNT_LIMIT
import com.datiip.rt.common.env.Container.JOB_CHANNEL_CONTAINER
import com.datiip.rt.common.env.Container.JOB_IDLE_COUNT
import com.datiip.rt.common.env.Container.MODEL_MESSAGE_QUEUE
import com.datiip.rt.common.netty.protocol.ChannelRegisterMessage
import com.datiip.rt.common.netty.protocol.StateResponseMessage
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelHandlerContext
import org.apache.flink.shaded.netty4.io.netty.channel.SimpleChannelInboundHandler
import org.apache.flink.shaded.netty4.io.netty.handler.timeout.IdleState
import org.apache.flink.shaded.netty4.io.netty.handler.timeout.IdleStateEvent
import org.slf4j.LoggerFactory
import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicInteger

/**
 * netty服务端，用于接收模型发送的地址信息
 *
 * created by Xiao Zeng on 2020/7/6
 */
class RegisterServerHandler : SimpleChannelInboundHandler<ChannelRegisterMessage>() {

    private val logger = LoggerFactory.getLogger(RegisterServerHandler::class.java)

    /**
     * 接收模型发送的地址信息，存储netty通信通道，同时进行心跳计数，连续三次失去心跳，将会触发模型的重启
     *
     * @param channelHandlerContext netty执行环境
     * @param channelRegisterMessage 地址注册信息
     */
    override fun channelRead0(channelHandlerContext: ChannelHandlerContext, channelRegisterMessage: ChannelRegisterMessage) {
        val modelID: String = channelRegisterMessage.modelID
        val address: InetSocketAddress = channelRegisterMessage.address
        logger.info("$modelID request address init service, target address:$address")
        // 存储netty通信通道
        JOB_CHANNEL_CONTAINER[modelID] = channelHandlerContext
        // 进行心跳计数
        JOB_IDLE_COUNT[modelID] = AtomicInteger(0)
        channelHandlerContext.writeAndFlush(StateResponseMessage.success("register address successfully!"))
    }

    override fun userEventTriggered(ctx: ChannelHandlerContext, evt: Any) {
        if (evt is IdleStateEvent) {
            when (evt.state()) {
                // 未收到模型的心跳信息
                IdleState.READER_IDLE -> {
                    logger.info("server read idle...")
                    /* 心跳丢失，客户端失去连接，删除相关信息，重启任务 */
                    JOB_CHANNEL_CONTAINER.filter { it.value == ctx }.forEach {
                        val count = JOB_IDLE_COUNT.computeIfAbsent(it.key) { AtomicInteger(0) }
                        if (count.get() >= JOB_IDLE_COUNT_LIMIT) {
                            logger.info("lost connection of ${it.key}, execute clean up.")
                            // 达到指定次数，清理数据
                            JOB_CHANNEL_CONTAINER.remove(it.key)
                            JOB_IDLE_COUNT.remove(it.key)
                            // 重启模型，使用的异步重启，此时仅会下发重启指令，由指令服务完成重启指令
                            MODEL_MESSAGE_QUEUE.put(ModelMessage(it.key, Action.RESTART))
                        } else {
                            // 未达到指定次数，计数器+1
                            val times = count.incrementAndGet()
                            logger.info("lost connection of the ${it.key} for the $times time.")
                        }
                    }
                }
                else -> {
                    logger.error("unreachable code")
                }
            }
        }
    }

    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        ctx.close()
    }
}
