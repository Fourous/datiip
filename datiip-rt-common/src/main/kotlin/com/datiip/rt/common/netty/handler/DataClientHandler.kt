/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.netty.handler

import com.datiip.rt.common.netty.protocol.StateResponseMessage
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelHandlerContext
import org.apache.flink.shaded.netty4.io.netty.channel.SimpleChannelInboundHandler
import org.apache.flink.streaming.api.functions.source.SourceFunction
import org.slf4j.LoggerFactory

/**
 * netty客户端数据接收handler
 *
 * created by Xiao Zeng on 2020/7/6
 */
class DataClientHandler(
    val modelID: String,
    val ctx: SourceFunction.SourceContext<ObjectNode>,
    // 当前模型中存在的mission列表，用于判断mission状态，存在于missionSet中的mission被认定为是运行状态
    val missionSet: MutableSet<String>
) : SimpleChannelInboundHandler<String>() {

    private val logger = LoggerFactory.getLogger(DataClientHandler::class.java)

    private val objectMapper = ObjectMapper().registerKotlinModule()
        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

    /**
     * 读取netty通道的数据
     *
     * @param channelHandlerContext netty执行环境
     * @param request 接受到的数据
     */
    override fun channelRead0(channelHandlerContext: ChannelHandlerContext, request: String) {
        val response = try {
            val objectNode = objectMapper.readValue(request, ObjectNode::class.java)
            val messageModelID = (objectNode["modelID"] as TextNode?)?.textValue()
            val missionID = (objectNode["id"] as TextNode?)?.textValue()
            val option = (objectNode["option"] as TextNode?)?.textValue()
            if (!messageModelID.isNullOrEmpty()) {
                ctx.collect(objectNode)
                logger.info("received message from register server.")
                if (!missionID.isNullOrEmpty() && !option.isNullOrEmpty()) {
                    when (option) {
                        // 提交模型任务时，将该missionID加入到missionSet
                        "add" -> missionSet.add(missionID)
                        // 删除模型任务时，将该missionID从missionSet中移除
                        "delete" -> missionSet.remove(missionID)
                    }
                }
                StateResponseMessage.success("receive netty data successfully")
            } else {
                StateResponseMessage.failure("there may be mistake while send message, the message [$messageModelID] does not match this model [$modelID]")
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            StateResponseMessage.failure("error message, $request")
        }
        channelHandlerContext.writeAndFlush(response)
    }

    /**
     * 通信出现异常时输出日志信息，并关闭netty通信通道
     */
    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        logger.warn("data client handler communicate exceptionally, ${cause.message}")
        ctx.close()
    }
}
