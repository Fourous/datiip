package com.datiip.rt.core

import com.datiip.rt.common.env.Container.JOB_CHANNEL_CONTAINER
import com.datiip.rt.dao.MissionDao
import com.datiip.rt.service.MissionService
import com.datiip.rt.service.ModelService
import com.datiip.rt.service.impl.MissionServiceImpl
import com.datiip.rt.service.impl.ModelServiceImpl
import com.datiip.rt.vo.request.ModelVo
import com.datiip.rt.vo.response.MissionStatus
import com.datiip.rt.vo.response.Response
import org.apache.commons.lang3.exception.ExceptionUtils
import org.slf4j.LoggerFactory

/**
 * 调试模型处理逻辑
 *
 * created by Xiao Zeng on 2020/11/13
 */
class DebugJobHandler(model: ModelVo) : JobHandler(model) {

    private val logger = LoggerFactory.getLogger(ModelJobHandler::class.java)

    private val modelService: ModelService = ModelServiceImpl()

    private val missionService: MissionService = MissionServiceImpl(modelService)

    /**
     * 提交完成之后，提交该模型关联的模型任务
     */
    fun finished() {
        // 启动模型后，关联查询所有的任务，并启动任务
        try {
            val missions = MissionDao.getMissionsByModelIDWithStatus(modelID, MissionStatus.RUNNING.name)
            missions.filter { it.missionJson != null && it.missionJson!!.isNotBlank() }.forEach {
                missionService.submitMission(it.missionJson!!)
            }
        } catch (e: Exception) {
            // ignored, 模型启动成功，但任务提交有失败，不作处理
            logger.error(ExceptionUtils.getStackTrace(e))
            logger.error("submit flink job graph successfully, but missions related restart failure, ${e.message}")
        }
    }

    override fun invoke(): Response {
        try {
            // 执行inlet
            invokeInlets()
            // 执行runlet
            invokeRunlets()
            // 为每个runlet添加中间输出，输出结果到rtw_result，由入库程序将数据写入对应的中间结果表
            addTempResultSink()
            // 执行outlet
            invokeOutlets()
            // 生成Job graph
            generateJobGraph()
            // 添加依赖jar文件
            attachJarFiles()
            // 提交job graph
            submitJobGraph()
            // 创建结果表
            createResultTables()
            // 创建中间结果表
            createTempTables()
            // 发送表的metadata信息到loader，用于数据的入库
            sendMetadataToLoader()
            // 启动关联的mission任务
            finished()
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            // 执行异常清理
            clean()
            throw e
        }
        return Response.OK
    }

    override fun clean() {
        // 模型启动、任务提交出现错误时执行清理
        // 移除netty通道
        JOB_CHANNEL_CONTAINER.remove(modelID)
        // 停止已提交的模型
        modelService.cancelJobWhileException(modelID)
    }
}
