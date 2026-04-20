/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.async

import com.datiip.rt.common.async.Action
import com.datiip.rt.common.async.ModelMessage
import com.datiip.rt.common.env.Container.MODEL_MESSAGE_QUEUE
import com.datiip.rt.service.ModelService
import com.datiip.rt.service.impl.ModelServiceImpl
import com.datiip.rt.vo.response.Error
import com.datiip.rt.vo.response.ModelState
import com.datiip.rt.vo.response.ModelStatus
import org.apache.commons.lang3.exception.ExceptionUtils
import org.slf4j.LoggerFactory
import java.util.function.Consumer

/**
 * 模型指令处理服务
 *
 * created by Xiao Zeng on 2020/7/7
 */
class ModelConsumer : Consumer<ModelMessage>, Runnable {

    private val logger = LoggerFactory.getLogger(ModelConsumer::class.java)

    /**
     * 模型服务
     */
    private val modelService: ModelService = ModelServiceImpl()

    /**
     * 模型消息执行逻辑
     */
    override fun accept(t: ModelMessage) {
        try {
            val status = modelService.status(t.modelID)
            // 状态检查，如果接口返回错误、或者模型的状态不是running，则执行指令，否则不执行任何操作
            if (status !is ModelState || status.status != ModelStatus.RUNNING) {
                val res = when (t.action) {
                    Action.START -> {
                        logger.info("async start model ${t.modelID}.")
                        modelService.start(t.modelID, false)
                    }
                    Action.STOP -> {
                        logger.info("async stop model ${t.modelID}.")
                        modelService.stop(t.modelID)
                    }
                    Action.RESTART -> {
                        logger.info("async start model ${t.modelID}.")
                        // 先停止服务
                        val stop = modelService.stop(t.modelID)
                        if (stop is Error) {
                            stop
                        } else {
                            // 模型停止成功才进行模型启动操作
                            modelService.start(t.modelID, false)
                        }
                    }
                    Action.DEBUG -> {
                        logger.info("async debug model ${t.modelID}.")
                        modelService.debug(t.modelID)
                    }
                    else -> {
                        logger.error("invalid action of model, only [START|STOP|RESTART|DEBUG] is allowed.")
                    }
                }
                // 指令执行失败，重新入队执行
                if (res is Error) {
                    if (t.retryCount < 3) {
                        t.retryCount++
                        MODEL_MESSAGE_QUEUE.put(t)
                    }
                }
            } else {
                logger.warn("${t.modelID} is running. ${t.action} action is ignored.")
                /*if (t.action == Action.STOP){
                    logger.info("async stop model ${t.modelID}.")
                    modelService.stop(t.modelID)
                }*/
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            logger.error("async execute model message $t exceptionally. please check system and cluster status.")
        }
    }

    override fun run() {
        while (true) {
            accept(MODEL_MESSAGE_QUEUE.take())
        }
    }
}
