/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.env

import com.datiip.rt.common.async.ModelMessage
import com.datiip.rt.common.netty.protocol.RequestMissionsMessage
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelHandlerContext
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/**
 * created by Xiao Zeng on 2020/4/12
 */
object Container {

    /**
     * 该容器保存所有注册的Channel
     * key ---> jobID
     * value ---> channelHandlerContext
     */
    val JOB_CHANNEL_CONTAINER: MutableMap<String, ChannelHandlerContext> = ConcurrentHashMap()

    /**
     * 模型消息队列
     */
    val MODEL_MESSAGE_QUEUE = ArrayBlockingQueue<ModelMessage>(32)

    /**
     * 任务失去连接计数
     */
    val JOB_IDLE_COUNT: MutableMap<String, AtomicInteger> = ConcurrentHashMap()

    /**
     * 查询模型的任务信息返回的消息队列
     */
    val MODEL_INFO_MESSAGE_QUEUE = ConcurrentHashMap<String, RequestMissionsMessage>(32)
}
