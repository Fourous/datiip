package com.datiip.rt.core

import com.datiip.rt.common.env.Container
import com.datiip.rt.service.ModelService
import com.datiip.rt.service.impl.ModelServiceImpl
import com.datiip.rt.vo.request.ModelVo
import com.datiip.rt.vo.response.Response
import org.apache.commons.lang3.exception.ExceptionUtils
import org.slf4j.LoggerFactory

/**
 * 系统模型提交逻辑
 *
 * created by Xiao Zeng on 2020/11/13
 */
class SystemJobHandler(model: ModelVo) : JobHandler(model) {

    private val logger = LoggerFactory.getLogger(ModelJobHandler::class.java)

    private val modelService: ModelService = ModelServiceImpl()

    override fun invoke(): Response {
        try {
            // 执行inlet
            invokeInlets()
            // 执行runlet
            invokeRunlets()
            // 执行outlet
            invokeOutlets()
            // 生成Job graph
            generateJobGraph()
            // 添加依赖jar文件
            attachJarFiles()
            // 提交job graph
            submitJobGraph()
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            clean()
            throw e
        }
        return Response.OK
    }

    override fun clean() {
        // 模型启动、任务提交出现错误时执行清理
        // 移除netty通道
        Container.JOB_CHANNEL_CONTAINER.remove(modelID)
        // 停止已提交的模型
        modelService.cancelJobWhileException(modelID)
    }
}

