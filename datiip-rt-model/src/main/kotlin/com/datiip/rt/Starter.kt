package com.datiip.rt

import avro.shaded.com.google.common.util.concurrent.ThreadFactoryBuilder
import com.datiip.rt.async.ModelConsumer
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.config.ApplicationConfig.diversionModelID
import com.datiip.rt.common.config.ApplicationConfig.loaderModelID
import com.datiip.rt.common.env.Container.MODEL_MESSAGE_QUEUE
import com.datiip.rt.common.netty.initializer.ServerChannelInitializer
import com.datiip.rt.core.CancelDebugModelScheduleTask
import com.datiip.rt.core.entrypoint.ClusterUtil
import com.datiip.rt.core.entrypoint.KillApplicationNotExistDB
import com.datiip.rt.service.impl.ModelServiceImpl
import com.datiip.rt.sync.ModelStateSync
import com.datiip.rt.util.Netty
import com.datiip.rt.vo.response.Error
import com.datiip.rt.vo.response.ErrorCase
import com.datiip.rt.vo.response.Response
import org.apache.flink.shaded.netty4.io.netty.channel.nio.NioEventLoopGroup
import org.slf4j.LoggerFactory
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

/**
 * 系统额外服务启动入口
 *
 * created by Xiao Zeng on 2020/5/6
 */
object Starter {

    private val logger = LoggerFactory.getLogger(Starter::class.java)

    /**
     * netty接收连接线程
     */
    private val boss = NioEventLoopGroup(1)

    /**
     * netty工作线程
     */
    private val worker = NioEventLoopGroup()

    private val modelService = ModelServiceImpl()

    /**
     * 模型指令执行线程池
     */
    private val executorService = ThreadPoolExecutor(
        1, 1, 0,
        TimeUnit.SECONDS, LinkedBlockingQueue(), ThreadFactoryBuilder().setNameFormat("model-message-consumer-%d").build()
    )

    /**
     * 模型状态定时同步线程池
     */
    private val modelStateSyncSchedule = Executors.newSingleThreadScheduledExecutor(ThreadFactoryBuilder().setNameFormat("model-state-sync-%d").build())

    /**
     * 定时取消调试模型线程池
     */
    private val cancelDebugModelSchedule = Executors.newSingleThreadScheduledExecutor(ThreadFactoryBuilder().setNameFormat("cancel-debug-model-%d").build())

    /**
     * 定时删除yarn上同yarn_session_info的queue和createUser相同的,且数据库里不存在的application线程池
     */
    private val killApplicationSchedule = Executors.newSingleThreadScheduledExecutor(ThreadFactoryBuilder().setNameFormat("model-kill-applicationId-%d").build())

    private const val oneDay: Long = 24 * 60 * 60 * 1000
    /**
     * 定时每天23:59:59
     */
    private val initDelay = ClusterUtil.getTimeMillis("23:59:59") - System.currentTimeMillis()
    private val initDelayResult = if (initDelay > 0) initDelay else oneDay + initDelay

    /**
     * 任务定时启动线程池
     */
    private val taskStartSchedule = Executors.newSingleThreadScheduledExecutor(ThreadFactoryBuilder().setNameFormat("model-state-sync-%d").build())

    /**
     * 任务定时停止线程池
     */
    private val taskStopSchedule = Executors.newSingleThreadScheduledExecutor(ThreadFactoryBuilder().setNameFormat("model-state-sync-%d").build())

    /**
     * 启动入口
     */
    fun start() {
        CompletableFuture.runAsync {
            // 启动netty服务端
            startRegisterServer()
            // 启动分流模型
            startDiversion()
            // 启动数据入库、异步通知模型
            startLoader()
            // 启动模型指令处理服务
            executorService.submit(ModelConsumer())
            // 启动定时同步模型状态服务
            modelStateSyncSchedule.scheduleAtFixedRate(ModelStateSync(), 0, 5, TimeUnit.MINUTES)
            // 启动调试模型自动取消服务
            cancelDebugModelSchedule.scheduleAtFixedRate(CancelDebugModelScheduleTask(), 0, 5, TimeUnit.MINUTES)
            //启动定时删除applicationId服务
            //killApplicationSchedule.scheduleAtFixedRate(KillApplicationNotExistDB(), initDelayResult, oneDay, TimeUnit.MILLISECONDS)
        }.whenComplete { _, ex ->
            ex?.printStackTrace()
            // 系统启动时不启动业务模型、任务
//            if (ex == null) // do something
        }
    }

    /**
     * 停止入口
     */
    fun stop() {
        // 清空模型消息队列
        MODEL_MESSAGE_QUEUE.clear()
        // 停止模型状态同步服务
        modelStateSyncSchedule.shutdown()
        // 停止调试模型自动取消服务
        cancelDebugModelSchedule.shutdown()
        // 停止模型指令执行服务
        executorService.shutdown()
        // 停止数据入库、异步通知模型
        stopLoader()
        // 停止分流模型
        stopDiversion()
        // 停止netty通信服务端
        stopRegisterServer()
    }

    /**
     * 启动netty服务端
     */
    private fun startRegisterServer() {
        val address = ApplicationConfig.registerServer
        logger.info("==================start register server==================")
        logger.info("binding address on ${address.hostName}:${address.port}")
        thread {
            Netty.createServer(boss, worker, address, ServerChannelInitializer())
        }
        logger.info("==================register server started==================")
    }

    /**
     * 停止netty服务端
     */
    private fun stopRegisterServer() {
        boss.shutdownGracefully()
        worker.shutdownGracefully()
    }

    /**
     * 启动分流模型
     */
    private fun startDiversion() {
        logger.info("==================start diversion job==================")
        when (val result = modelService.start(diversionModelID, true)) {
            Response.OK -> logger.info("==================start diversion job successfully==================")
            Response.NOT_FOUND -> logger.error("==================diversion job does not exist==================")
            is Error -> {
                if (result.case == ErrorCase.IS_RUNNING.case) {
                    logger.warn("==================diversion is already running, ignored==================")
                } else {
                    logger.error("==================start diversion job exceptionally==================", result.message)
                }
            }
            else -> logger.warn("unreachable code.")
        }
    }

    /**
     * 停止分流模型
     */
    private fun stopDiversion() {
        modelService.stop(diversionModelID)
    }

    /**
     * 启动数据入库、异步通知模型
     */
    private fun startLoader() {
        logger.info("==================start loader job==================")
        when (val result = modelService.start(loaderModelID, true)) {
            Response.OK -> logger.info("==================start loader job successfully==================")
            Response.NOT_FOUND -> logger.error("==================loader job does not exist==================")
            is Error -> {
                if (result.case == ErrorCase.IS_RUNNING.case) {
                    logger.warn("==================loader is already running, ignored==================")
                } else {
                    logger.error("==================start loader job exceptionally==================", result.message)
                }
            }
            else -> logger.warn("unreachable code.")
        }
    }

    /**
     * 停止数据入库、异步通知模型
     */
    private fun stopLoader() {
        modelService.stop(loaderModelID)
    }
}
