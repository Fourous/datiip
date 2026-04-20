/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.service.impl

import com.datiip.rt.common.config.ApplicationConfig.diversionModelID
import com.datiip.rt.common.config.ApplicationConfig.loaderModelID
import com.datiip.rt.common.env.Container.JOB_CHANNEL_CONTAINER
import com.datiip.rt.common.env.Container.MODEL_INFO_MESSAGE_QUEUE
import com.datiip.rt.common.vo.mission.MissionVo
import com.datiip.rt.common.netty.protocol.DiversionMessageOfMission
import com.datiip.rt.common.netty.protocol.LoaderMessageOfMission
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.netty.protocol.RequestMissionsMessage
import com.datiip.rt.dao.MissionDao
import com.datiip.rt.service.MissionService
import com.datiip.rt.service.ModelService
import com.datiip.rt.util.Netty
import com.datiip.rt.vo.Option
import com.datiip.rt.vo.response.Error
import com.datiip.rt.vo.response.ErrorCase
import com.datiip.rt.vo.response.MissionStatus
import com.datiip.rt.vo.response.ModelState
import com.datiip.rt.vo.response.ModelStatus
import com.datiip.rt.vo.response.Response
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.commons.lang3.exception.ExceptionUtils
import org.slf4j.LoggerFactory
import java.util.UUID
import java.util.concurrent.TimeUnit

/**
 * 模型任务管理服务
 *
 * Created by lengwh on 2020-4-17.
 */
class MissionServiceImpl(val modelService: ModelService) : MissionService {

    private val logger = LoggerFactory.getLogger(MissionServiceImpl::class.java)

    override fun submitMission(missionJson: String): Any {

        return try {
            val objectMapper = ObjectMapper().registerKotlinModule()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            val mission = objectMapper.readValue(missionJson, MissionVo::class.java)
            val missionID = mission.id
            val modelID = mission.modelID
            val start = System.currentTimeMillis()
            // 检查模型的运行状态，模型初始启动时，由于资源的分配问题，会存在模型提交成功，但是为初始化完成的问题
            // 等待模型状态运行起来之后执行模型任务的提交
            // 此处存在问题，可能对应的模型并未运行，查询模型状态的结果将是Error，会导致程序继续等待，知道30s后超时
            do {
                val modelStatus = modelService.status(modelID)
                if (System.currentTimeMillis() - start >= TimeUnit.SECONDS.toMillis(30)) throw RuntimeException("model $modelID is not running.")
            } while (modelStatus !is ModelState || modelStatus.status != ModelStatus.RUNNING)
            //提交给过滤分流任务
            val diversionMission = mission.diversionMission
            val diversionMissionNettyVo = DiversionMessageOfMission()
            diversionMissionNettyVo.id = missionID
            diversionMissionNettyVo.modelID = mission.modelID
            diversionMissionNettyVo.option = Option.ADD.value
            diversionMissionNettyVo.labels = diversionMission.labels
            diversionMissionNettyVo.conditions = diversionMission.conditions
            val diversionMessage = objectMapper.writeValueAsString(diversionMissionNettyVo)

            try {
                Netty.sendMessage(diversionModelID, diversionMessage).get(30, TimeUnit.SECONDS)
            } catch (e: Exception) {
                logger.error(ExceptionUtils.getStackTrace(e))
                return Error(ErrorCase.ERROR.case, "${mission.id} submit failure! send message to diversion job failure or time out.")
            }

            //提交给模型任务
            val modelMission = mission.modelMission
            val modelMissionNettyVo = ModelMessageOfMission()
            modelMissionNettyVo.id = missionID
            modelMissionNettyVo.modelID = mission.modelID
            modelMissionNettyVo.option = Option.ADD.value
            modelMissionNettyVo.runlets = modelMission.runlets

            val modelMessage = objectMapper.writeValueAsString(modelMissionNettyVo)
            try {
                Netty.sendMessage(modelID, modelMessage).get(30, TimeUnit.SECONDS)
            } catch (e: Exception) {
                logger.error(ExceptionUtils.getStackTrace(e))
                return Error(ErrorCase.ERROR.case, "${mission.id} submit failure! send message to mission job failure or time out.")
            }

            //提交给loader的任务
            val notify = mission.notify
            val loaderMissionVo = LoaderMessageOfMission()
            loaderMissionVo.id = missionID
            loaderMissionVo.modelID = mission.modelID
            loaderMissionVo.option = Option.ADD.value
            loaderMissionVo.notify = notify
            val loaderMessage = objectMapper.writeValueAsString(loaderMissionVo)
            try {
                Netty.sendMessage(loaderModelID, loaderMessage).get(30, TimeUnit.SECONDS)
            } catch (e: Exception) {
                logger.error(ExceptionUtils.getStackTrace(e))
                return Error(ErrorCase.ERROR.case, "${mission.id} submit failure! send message to loader job failure or time out.")
            }
            //入库
            MissionDao.insertOrUpdate(
                mission.id,
                mission.modelID,
                mission.startTime,
                mission.endTime,
                mission.userID,
                missionJson
            )
            Response.OK
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "mission submit exceptionally, ${e.message}")
        }
    }

    /**
     * 删除模型任务依赖于提交模型任务时的mission json
     * 如果mission json存在，则分别向分流模型、普通模型、入库模型发送删除任务的指令信息
     *
     * @param missionID 任务id
     */
    override fun deleteMission(missionID: String): Any {
        return try {
            val res = MissionDao.get(missionID)
            when {
                res == null -> {
                    Response.NOT_FOUND
                }
                res.missionJson.isNullOrEmpty() -> {
                    Error(ErrorCase.ERROR.case, "empty mission.")
                }
                else -> {
                    val objectMapper = ObjectMapper().registerKotlinModule()
                        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    val missionJson = res.missionJson
                    val mission = objectMapper.readValue(missionJson, MissionVo::class.java)
                    val modelID = mission.modelID

                    //移除过滤分流任务
                    val diversionMissionNettyVo = DiversionMessageOfMission()
                    diversionMissionNettyVo.id = missionID
                    diversionMissionNettyVo.modelID = mission.modelID
                    diversionMissionNettyVo.option = Option.DELETE.value
                    val diversionMessage = objectMapper.writeValueAsString(diversionMissionNettyVo)

                    try {
                        Netty.sendMessage(diversionModelID, diversionMessage).get(30, TimeUnit.SECONDS)
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                        return Error(ErrorCase.ERROR.case, "${mission.id} submit failure! send message to diversion job failure or time out.")
                    }

                    //移除模型任务
                    val modelMissionNettyVo = ModelMessageOfMission()
                    modelMissionNettyVo.id = missionID
                    modelMissionNettyVo.modelID = mission.modelID
                    modelMissionNettyVo.option = Option.DELETE.value
                    val modelMessage = objectMapper.writeValueAsString(modelMissionNettyVo)

                    try {
                        Netty.sendMessage(modelID, modelMessage).get(30, TimeUnit.SECONDS)
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                        return Error(ErrorCase.ERROR.case, "${mission.id} submit failure! send message to mission job failure or time out.")
                    }

                    //移除入库任务
                    val loaderMissionNettyVo = LoaderMessageOfMission()
                    loaderMissionNettyVo.id = missionID
                    loaderMissionNettyVo.modelID = mission.modelID
                    loaderMissionNettyVo.option = Option.DELETE.value
                    val loaderMessage = objectMapper.writeValueAsString(loaderMissionNettyVo)

                    try {
                        Netty.sendMessage(loaderModelID, loaderMessage).get(30, TimeUnit.SECONDS)
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                        return Error(ErrorCase.ERROR.case, "${mission.id} submit failure! send message to loader job failure or time out.")
                    }

                    MissionDao.update(missionID, MissionStatus.STOP.name)
                    Response.OK
                }
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "delete mission exceptionally, ${e.message}")
        }
    }

    override fun getMissionDetail(missionID: String): Any {
        return try {
            val res = MissionDao.get(missionID)
            if (res == null) {
                Response.NOT_FOUND
            } else {
                // 将json格式的string转成map，便于页面查看
                val objectMapper = ObjectMapper().registerKotlinModule()
                    .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                val mission: Map<String, Any> = if (!res.missionJson.isNullOrEmpty()) {
                    objectMapper.readValue(res.missionJson!!)
                } else {
                    mapOf()
                }
                mission
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "get mission detail exceptionally, ${e.message}")
        }
    }

    override fun getMissionStatus(missionID: String): Any {
        return try {
            val res = MissionDao.get(missionID)
            if (res == null) {
                Response.NOT_FOUND
            } else {
                // 通过向模型发送查询mission列表消息，如果此missionID存在于mission列表中，则认为mission、处于运行状态
                val modelID = res.modelID
                val missionStatus = if (!modelID.isNullOrEmpty()) {
                    val channelHandlerContext = JOB_CHANNEL_CONTAINER[modelID]
                    if (channelHandlerContext == null) {
                        MissionStatus.STOP.name
                    } else {
                        // 消息id，通过消息id关联异步返回的netty消息
                        val messageID = UUID.randomUUID().toString()
                        channelHandlerContext.writeAndFlush(RequestMissionsMessage(messageID, modelID))
                        val start = System.currentTimeMillis()
                        var message: RequestMissionsMessage?
                        do {
                            message = MODEL_INFO_MESSAGE_QUEUE[messageID]
                            Thread.sleep(50)
                        } while (message == null && System.currentTimeMillis() - start < TimeUnit.SECONDS.toMillis(5))
                        // 接收到模型列表消息后，将消息存队列中移除，释放内存
                        MODEL_INFO_MESSAGE_QUEUE.remove(messageID)
                        if (message != null && message.missions.contains(missionID)) {
                            MissionStatus.RUNNING.name
                        } else {
                            MissionStatus.STOP.name
                        }
                    }
                } else {
                    res.missionStatus ?: MissionStatus.STOP.name
                }
                val response: MutableMap<String, Any> = mutableMapOf()
                response["missionID"] = missionID
                response["status"] = missionStatus
                response["message"] = ""
                response
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "get mission status exceptionally, ${e.message}")
        }
    }

    override fun getMissionCountByModelID(modelID: String): Int {
        return try {
            MissionDao.getMissionCountByModelID(modelID)
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            0
        }
    }

    override fun getAllMissionCount(): Map<String, Int> {
        return try {
            MissionDao.getAllMissionCount()
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            mapOf()
        }
    }
}
