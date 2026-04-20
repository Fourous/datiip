/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All right reserved.
 ******************************************************************************/

package com.datiip.rt.util

import com.datiip.rt.common.env.Container.JOB_CHANNEL_CONTAINER
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.shaded.netty4.io.netty.bootstrap.ServerBootstrap
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelFuture
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelInitializer
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelOption
import org.apache.flink.shaded.netty4.io.netty.channel.nio.NioEventLoopGroup
import org.apache.flink.shaded.netty4.io.netty.channel.socket.SocketChannel
import org.apache.flink.shaded.netty4.io.netty.channel.socket.nio.NioServerSocketChannel
import org.slf4j.LoggerFactory
import java.net.InetSocketAddress

/**
 * netty通信工具类
 *
 * created by Xiao Zeng on 2020/4/2
 */

object Netty {

    private val logger = LoggerFactory.getLogger(Netty::class.java)

    /**
     * 创建netty通信服务端
     *
     * @param boss netty接收请求线程池
     * @param worker netty执行请求线程池
     * @param address netty通信服务端的绑定地址
     * @param channelInitializer netty的消息处理类初始化器
     */
    fun createServer(boss: NioEventLoopGroup, worker: NioEventLoopGroup, address: InetSocketAddress, channelInitializer: ChannelInitializer<SocketChannel>) {
        try {
            val bootstrap = ServerBootstrap()
            bootstrap.group(boss, worker)
                .channel(NioServerSocketChannel::class.java)
                .option(ChannelOption.SO_BACKLOG, 128)
                .childHandler(channelInitializer)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
            /* 绑定地址并且开始监听 */
            val future = bootstrap.bind(address).sync()
            /* 继续监听 */
            future.channel().closeFuture().sync()
        } catch (e: InterruptedException) {
            logger.error(ExceptionUtils.getStackTrace(e))
        } finally {
            boss.shutdownGracefully()
            worker.shutdownGracefully()
        }
    }

    /**
     * 发送netty消息
     *
     * @param modelID 模型ID
     * @param msg 消息实体（客户端、服务端的类型需要一致）
     * @throws InterruptedException
     */
    fun sendMessage(modelID: String, msg: Any): ChannelFuture {
        val ctx = JOB_CHANNEL_CONTAINER[modelID] ?: throw IllegalArgumentException("cannot find channel of $modelID")
        /* 发送消息 */
        return ctx.writeAndFlush(msg)
    }
}



