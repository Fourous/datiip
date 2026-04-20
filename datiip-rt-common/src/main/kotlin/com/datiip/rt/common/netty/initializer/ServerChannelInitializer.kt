/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.netty.initializer

import com.datiip.rt.common.netty.handler.DataServerHandler
import com.datiip.rt.common.netty.handler.ModelInfoServerHandler
import com.datiip.rt.common.netty.handler.RegisterServerHandler
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelInitializer
import org.apache.flink.shaded.netty4.io.netty.channel.socket.SocketChannel
import org.apache.flink.shaded.netty4.io.netty.handler.codec.serialization.ClassResolvers
import org.apache.flink.shaded.netty4.io.netty.handler.codec.serialization.ObjectDecoder
import org.apache.flink.shaded.netty4.io.netty.handler.codec.serialization.ObjectEncoder
import org.apache.flink.shaded.netty4.io.netty.handler.timeout.IdleStateHandler

class ServerChannelInitializer : ChannelInitializer<SocketChannel>() {

    override fun initChannel(socketChannel: SocketChannel) {
        socketChannel.pipeline().addLast(
            /* 启用对象传输 */
            ObjectDecoder(Integer.MAX_VALUE, ClassResolvers.cacheDisabled(ClassLoader.getSystemClassLoader())),
            ObjectEncoder(),
            /* 心跳处理 */
            IdleStateHandler(60, 0, 0),
            /* 地址注册处理 */
            RegisterServerHandler(),
            /* 数据发送结果处理 */
            DataServerHandler(),
            /* 模型信息查询 */
            ModelInfoServerHandler())
    }
}
