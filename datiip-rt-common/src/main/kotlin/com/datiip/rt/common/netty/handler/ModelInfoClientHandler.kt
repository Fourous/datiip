package com.datiip.rt.common.netty.handler

import com.datiip.rt.common.netty.protocol.RequestMissionsMessage
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelHandlerContext
import org.apache.flink.shaded.netty4.io.netty.channel.SimpleChannelInboundHandler
import org.slf4j.LoggerFactory

/**
 * netty客户端，用于flink引擎服务查询模型包含的mission列表
 *
 * created by Xiao Zeng on 2020/7/21
 */
class ModelInfoClientHandler(val missionSet: MutableSet<String>) : SimpleChannelInboundHandler<RequestMissionsMessage>() {

    private val logger = LoggerFactory.getLogger(ModelInfoClientHandler::class.java)

    /**
     * 返回自身保存的所有missionID集合，由于netty通信算子并行度为1，仅保存在内存中即可
     */
    override fun channelRead0(ctx: ChannelHandlerContext, infoMessage: RequestMissionsMessage) {
        logger.info(infoMessage.toString())
        // 添加自身所有的mission集合列表
        infoMessage.missions.addAll(missionSet)
        // 返回数据
        ctx.writeAndFlush(infoMessage)
    }

    /**
     * 通信异常时关闭通信通道
     */
    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        ctx.close()
    }
}
