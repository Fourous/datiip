/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.svr

import com.datiip.rt.common.vo.voice.AfpMonitorVo
import com.datiip.rt.common.vo.voice.InLidKwsMonitorVo
import com.datiip.rt.common.vo.voice.KwsMonitorVo
import com.datiip.rt.common.vo.voice.LidMonitorVo
import com.datiip.rt.common.vo.voice.TargetVo
import com.datiip.rt.common.vo.voice.VPMonitorVo
import com.datiip.rt.svr.service.impl.VoiceServiceImpl
import com.datiip.rt.vo.response.Error
import com.datiip.rt.vo.response.Response
import io.ktor.application.Application
import io.ktor.application.call
import io.ktor.http.HttpStatusCode
import io.ktor.locations.KtorExperimentalLocationsAPI
import io.ktor.request.receive
import io.ktor.response.respond
import io.ktor.routing.Routing
import io.ktor.routing.delete
import io.ktor.routing.get
import io.ktor.routing.post
import io.ktor.routing.routing
import io.ktor.util.KtorExperimentalAPI
import org.slf4j.LoggerFactory
import kotlin.collections.set

/**
 * Created by YouWei Zhang on 2020/3/31.
 */
@KtorExperimentalAPI
@KtorExperimentalLocationsAPI
fun Application.main() {

    routing {
        /** 语音相关接口 */
        voices()
    }
}

/**
 * 处理服务返回数据以及对应的http状态码
 * {
 *    "success": boolean,
 *    "message": string | "data": Any
 * }
 * 1、请求正常：success为true，data为返回的数据，
 * 2、请求参数异常、服务执行异常： success为false，返回失败信息message
 */
fun handleStatus(response: Any): Pair<HttpStatusCode, Map<String, Any>> {
    val res = mutableMapOf<String, Any>()
    return when (response) {
        is Error -> {
            res["message"] = response.message
            res["success"] = false
            HttpStatusCode.InternalServerError to res
        }
        Response.NOT_FOUND -> {
            res["message"] = response
            res["success"] = false
            HttpStatusCode.BadRequest to res
        }
        else -> {
            res["data"] = response
            res["success"] = true
            HttpStatusCode.OK to res
        }
    }
}


/**
 * 语音中台相关的模型、模型任务管理
 * 六个语音算子都有唯一的模型ID作为识别，所有的模型任务都将分发到指定的模型中
 * 通过历程进行构建的语音模型不在此处管理，将被看做普通的模型
 *
 * @see com.datiip.rt.svr.constants.VoiceConstants
 */
@KtorExperimentalLocationsAPI
fun Routing.voices() {

    val logger = LoggerFactory.getLogger("ktor.voices")

    val voiceService = VoiceServiceImpl()

    /*****************************************声纹布控  start********************************************/
    /**
     * 启动声纹布控模型
     */
    get("/Monitor/VPMonitor/start") {
        val response = voiceService.startMonitorVPMonitor()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 停止声纹布控模型
     */
    get("/Monitor/VPMonitor/stop") {
        val response = voiceService.stopMonitorVPMonitor()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 提交声纹布控任务
     */
    post("/Monitor/VPMonitor") {
        val reqData = call.receive(VPMonitorVo::class)
        logger.info("request parameter is: $reqData")
        val response = voiceService.monitorVPMonitor(reqData.sourceId, reqData.vps)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 删除指定的声纹布控任务
     */
    delete("/Monitor/VPMonitor/{id}") {
        val missionID = call.parameters["id"] ?: ""
        logger.info("request parameter is: $missionID")
        val response = voiceService.unMonitorVPMonitor(missionID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }
    /*****************************************声纹布控  end********************************************/

    /*****************************************目标号码语音订阅  start********************************************/
    /**
     * 启动目标号码语音订阅模型
     */
    get("/Monitor/target/start") {
        val response = voiceService.startMonitorTarget()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 停止目标号码语音订阅模型
     */
    get("/Monitor/target/stop") {
        val response = voiceService.stopMonitorTarget()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 提交目标号码语音订阅任务
     */
    post("/Monitor/target") {
        val reqData = call.receive(TargetVo::class)
        logger.info("request parameter is: $reqData")
        val response = voiceService.monitorTarget(reqData.sourceId, reqData.targets)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 删除指定的目标号码语音订阅任务
     */
    delete("/Monitor/target/{id}") {
        val missionID = call.parameters["id"] ?: ""
        logger.info("request parameter is: $missionID")
        val response = voiceService.unMonitorTarget(missionID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }
    /*****************************************目标号码语音订阅  end********************************************/

    /*****************************************特定语种语音订阅  start********************************************/
    /**
     * 启动特定语种语音订阅模型
     */
    get("/Monitor/LidMonitor/start") {
        val response = voiceService.startMonitorLidMonitor()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 停止特定语种语音订阅模型
     */
    get("/Monitor/LidMonitor/stop") {
        val response = voiceService.stopMonitorLidMonitor()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 提交特定语种语音订阅任务
     */
    post("/Monitor/LidMonitor") {
        val reqData = call.receive(LidMonitorVo::class)
        logger.info("request parameter is: $reqData")
        val response = voiceService.monitorLidMonitor(reqData.sourceId, reqData.targets)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 删除指定的特定语种语音订阅任务
     */
    delete("/Monitor/LidMonitor/{id}") {
        val missionID = call.parameters["id"] ?: ""
        logger.info("request parameter is: $missionID")
        val response = voiceService.unMonitorLidMonitor(missionID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }
    /*****************************************特定语种语音订阅  end********************************************/

    /*****************************************语音关键词布控  start********************************************/
    /**
     * 启动语音关键词布控模型
     */
    get("/Monitor/KwsMonitor/start") {
        val response = voiceService.startMonitorKwsMonitor()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 停止语音关键词布控模型
     */
    get("/Monitor/KwsMonitor/stop") {
        val response = voiceService.stopMonitorKwsMonitor()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 提交语音关键词布控任务
     */
    post("/Monitor/KwsMonitor") {
        val reqData = call.receive(KwsMonitorVo::class)
        logger.info("request parameter is: $reqData")
        val response = voiceService.monitorKwsMonitor(reqData.sourceId, reqData.kws)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 删除指定的语音关键词布控任务
     */
    delete("/Monitor/KwsMonitor/{id}") {
        val missionID = call.parameters["id"] ?: ""
        logger.info("request parameter is: $missionID")
        val response = voiceService.unMonitorKwsMonitor(missionID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }
    /*****************************************语音关键词布控  end********************************************/

    /*****************************************语种无关关键词布控  start********************************************/
    /**
     * 启动语种无关关键词布控模型
     */
    get("/Monitor/InLidKwsMonitor/start") {
        val response = voiceService.startMonitorInLidKwsMonitor()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 停止语种无关关键词布控模型
     */
    get("/Monitor/InLidKwsMonitor/stop") {
        val response = voiceService.stopMonitorInLidKwsMonitor()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 提交语种无关关键词布控任务
     */
    post("/Monitor/InLidKwsMonitor") {
        val reqData = call.receive(InLidKwsMonitorVo::class)
        logger.info("request parameter is: $reqData")
        val response = voiceService.monitorInLidKwsMonitor(reqData.sourceId, reqData.inLidKws)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 删除指定的语种无关关键词布控任务
     */
    delete("/Monitor/InLidKwsMonitor/{id}") {
        val missionID = call.parameters["id"] ?: ""
        logger.info("request parameter is: $missionID")
        val response = voiceService.unMonitorInLidKwsMonitor(missionID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }
    /*****************************************语种无关关键词布控  end********************************************/


    /*****************************************音频指纹布控  start********************************************/
    /**
     * 启动音频指纹布控模型
     */
    get("/Monitor/AfpMonitor/start") {
        val response = voiceService.startMonitorInAfpMonitor()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 停止音频指纹布控模型
     */
    get("/Monitor/AfpMonitor/stop") {
        val response = voiceService.stopMonitorInAfpMonitor()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 提交音频指纹布控任务
     */
    post("/Monitor/AfpMonitor") {
        val reqData = call.receive(AfpMonitorVo::class)
        logger.info("request parameter is: $reqData")
        val response = voiceService.monitorInAfpMonitor(reqData.sourceId, reqData.afps)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 删除指定的音频指纹布控任务
     */
    delete("/Monitor/AfpMonitor/{id}") {
        val missionID = call.parameters["id"] ?: ""
        logger.info("request parameter is: $missionID")
        val response = voiceService.unMonitorInAfpMonitor(missionID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }
    /*****************************************音频指纹布控  end********************************************/
}
