package com.datiip.rt.common.netty.handler

import com.datiip.rt.common.env.Container.MODEL_INFO_MESSAGE_QUEUE
import com.datiip.rt.common.netty.protocol.RequestMissionsMessage
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelHandlerContext
import org.apache.flink.shaded.netty4.io.netty.channel.SimpleChannelInboundHandler
import org.slf4j.LoggerFactory

/**
 * netty服务端，用于发送查询mission列表指令
 *
 * created by Xiao Zeng on 2020/7/21
 */
class ModelInfoServerHandler : SimpleChannelInboundHandler<RequestMissionsMessage>() {

    private val logger = LoggerFactory.getLogger(ModelInfoServerHandler::class.java)

    /**
     * flink引擎服务发送查询指令后，在此处接收模型返回的mission列表数据，然后将数据写入到队列中
     */
    override fun channelRead0(ctx: ChannelHandlerContext, infoMessage: RequestMissionsMessage) {
        logger.info("${infoMessage.modelID}:${infoMessage.missions.joinToString(",")}")
        MODEL_INFO_MESSAGE_QUEUE[infoMessage.messageID] = infoMessage
    }

    /**
     * 通信异常时关闭通道
     */
    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        ctx.close()
    }
}
