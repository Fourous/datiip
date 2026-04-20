/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.netty.initializer

import com.datiip.rt.common.netty.handler.DataClientHandler
import com.datiip.rt.common.netty.handler.ModelInfoClientHandler
import com.datiip.rt.common.netty.handler.RegisterClientHandler
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelInitializer
import org.apache.flink.shaded.netty4.io.netty.channel.socket.SocketChannel
import org.apache.flink.shaded.netty4.io.netty.handler.codec.serialization.ClassResolvers
import org.apache.flink.shaded.netty4.io.netty.handler.codec.serialization.ObjectDecoder
import org.apache.flink.shaded.netty4.io.netty.handler.codec.serialization.ObjectEncoder
import org.apache.flink.shaded.netty4.io.netty.handler.timeout.IdleStateHandler
import org.apache.flink.streaming.api.functions.source.SourceFunction

class ClientChannelInitializer(
    val modelID: String,
    val ctx: SourceFunction.SourceContext<ObjectNode>
) : ChannelInitializer<SocketChannel>() {

    private val missions = mutableSetOf<String>()

    override fun initChannel(socketChannel: SocketChannel) {
        socketChannel.pipeline().addLast(
            /* 添加对象传输 */
            ObjectDecoder(Integer.MAX_VALUE, ClassResolvers.cacheDisabled(null)),
            ObjectEncoder(),
            /* 心跳处理 */
            IdleStateHandler(0, 0, 30),
            /* 接收注册地址结果的处理方法 */
            RegisterClientHandler(modelID),
            /* 接收到条件更新请求的处理方法 */
            DataClientHandler(modelID, ctx, missions),
            /* 模型信息查询 */
            ModelInfoClientHandler(missions))
    }
}
