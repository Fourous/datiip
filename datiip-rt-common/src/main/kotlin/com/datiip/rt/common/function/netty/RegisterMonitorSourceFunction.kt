/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All right reserved.
 ******************************************************************************/

package com.datiip.rt.common.function.netty

import com.datiip.rt.common.netty.initializer.ClientChannelInitializer
import com.datiip.rt.common.netty.protocol.ChannelRegisterMessage
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.shaded.netty4.io.netty.bootstrap.Bootstrap
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelFuture
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelFutureListener
import org.apache.flink.shaded.netty4.io.netty.channel.ConnectTimeoutException
import org.apache.flink.shaded.netty4.io.netty.channel.nio.NioEventLoopGroup
import org.apache.flink.shaded.netty4.io.netty.channel.socket.nio.NioSocketChannel
import org.apache.flink.streaming.api.functions.source.SourceFunction
import org.slf4j.LoggerFactory
import java.io.Serializable
import java.net.ConnectException
import java.net.InetSocketAddress

/**
 * netty通信算子
 * 每个模型会被添加一个netty通信算子
 * 1、初始化时会将自身的IP、Port发送给flink引擎服务
 * 2、flink引擎服务保持此会话的长连接，用于后续的数据传递
 * 3、flink引擎提交模型任务、获取mission信息、监测模型存活状态（心跳）、发送metadata信息时会使用到netty通道
 * ps： 若不想维持长连接，flink引擎需要保存模型的通信地址而不是保存通道
 *
 * created by Xiao Zeng on 2020/4/2
 */
class RegisterMonitorSourceFunction(
    private val modelID: String,
    private val registerServer: InetSocketAddress
) : SourceFunction<ObjectNode>, Serializable {

    private val logger = LoggerFactory.getLogger(RegisterMonitorSourceFunction::class.java)

    /**
     * netty通信客户端执行线程
     */
    @Transient
    private lateinit var nioEventLoopGroup: NioEventLoopGroup

    /**
     * 任务运行状态
     */
    private var running = true

    /**
     * 相当于一个netty source function，用于接收netty消息
     *
     * @param ctx flink执行环境
     */
    override fun run(ctx: SourceFunction.SourceContext<ObjectNode>) {
        // 当模型处于运行状态时，会一直尝试连接到flink引擎服务，因为一旦netty通信服务故障将导致此模型不受管控，无法提交、删除模型任务以及其它的附加功能
        while (running) {
            nioEventLoopGroup = NioEventLoopGroup()
            try {
                val channelFuture = Bootstrap()
                    .group(nioEventLoopGroup)
                    .channel(NioSocketChannel::class.java)
                    .handler(ClientChannelInitializer(modelID, ctx))
                    .connect(registerServer)
                // 失败重连
                channelFuture.addListener(object : ChannelFutureListener {
                    override fun operationComplete(future: ChannelFuture) {
                        if (future.isSuccess) {
                            logger.info("connect to server successfully.")
                        } else {
                            logger.info("failed to connect to server")
                            channelFuture.channel().close()
                            channelFuture.cancel(true)
                        }
                    }
                })
                channelFuture!!.sync()
                // 读取当前连接的本地地址，发送给flink引擎服务，flink引擎服务保存当前的netty通信通道
                val localAddress = channelFuture.channel().localAddress()
                channelFuture.channel().writeAndFlush(ChannelRegisterMessage(modelID, localAddress as InetSocketAddress))
                channelFuture.channel().closeFuture().sync()
            } catch (e: ConnectTimeoutException) {
                logger.error(ExceptionUtils.getStackTrace(e))
            } catch (e: ConnectException) {
                logger.error(ExceptionUtils.getStackTrace(e))
            } finally {
                nioEventLoopGroup.shutdownGracefully()
            }
        }
    }

    /**
     * 模型停止时，关闭netty通信通道，释放资源
     */
    override fun cancel() {
        running = false
        nioEventLoopGroup.shutdownGracefully()
    }
}
