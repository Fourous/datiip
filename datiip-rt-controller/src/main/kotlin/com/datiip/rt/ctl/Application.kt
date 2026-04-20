/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.ctl

import com.datiip.rt.Starter
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.vo.mission.MissionVo
import com.datiip.rt.ctl.entity.ModelAction
import com.datiip.rt.functor.entity.FunctorEntity
import com.datiip.rt.service.impl.*
import com.datiip.rt.vo.request.MiddleModelVo
import com.datiip.rt.vo.request.ModelVo
import com.datiip.rt.vo.response.Error
import com.datiip.rt.vo.response.ErrorCase
import com.datiip.rt.vo.response.Response
import com.fasterxml.jackson.core.util.DefaultIndenter
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.ktor.application.Application
import io.ktor.application.call
import io.ktor.application.install
import io.ktor.features.ContentNegotiation
import io.ktor.http.HttpStatusCode
import io.ktor.http.content.PartData
import io.ktor.http.content.forEachPart
import io.ktor.jackson.jackson
import io.ktor.locations.KtorExperimentalLocationsAPI
import io.ktor.locations.Locations
import io.ktor.request.receive
import io.ktor.request.receiveMultipart
import io.ktor.response.respond
import io.ktor.routing.*
import io.ktor.util.KtorExperimentalAPI
import kotlinx.io.core.readBytes
import org.slf4j.LoggerFactory
import java.util.*

/**
 * Created by YouWei Zhang on 2020/3/31.
 */

fun main(args: Array<String>): Unit = io.ktor.server.netty.EngineMain.main(args)

@KtorExperimentalAPI
@KtorExperimentalLocationsAPI
fun Application.main() {

    install(Locations)

    install(ContentNegotiation) {
        jackson {
            // 接收数据格式化
            configure(SerializationFeature.INDENT_OUTPUT, true)
            // 接收数据时忽略未知属性
            configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
            setDefaultPrettyPrinter(DefaultPrettyPrinter().apply {
                indentArraysWith(DefaultPrettyPrinter.FixedSpaceIndenter.instance)
                indentObjectsWith(DefaultIndenter("  ", "\n"))
            })
        }
    }

    routing {
        get("/health") {
            call.respond(mapOf("success" to true, "data" to "OK"))
        }
        // 模型相关接口
        models()
        // 任务相关接口
        missions()
        // 算子管理相关接口
        functors()
        cmp()
        // flink sql相关接口
        //sql()
    }
    // 系统启动时，启动netty通信服务、分流模型、数据入库模型、模型断线重启服务、模型状态同步服务、调试模型自动取消服务
    if (!ApplicationConfig.localDev) {
        Starter.start()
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

@KtorExperimentalLocationsAPI
fun Routing.models() {
    val modelService = ModelServiceImpl()

    val logger = LoggerFactory.getLogger("ktor.models")

    // 使用jackson进行数据的序列化、反序列化
    val objectMapper = ObjectMapper().registerKotlinModule()
        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

    /**
     * 注册模型服务接口
     * 正式注册的服务没有每个算子的输入输出统计信息
     */
    put("/models/{id}") {
        val response = try {
            val receive = call.receive(ModelVo::class)
            val modelJson = objectMapper.writeValueAsString(receive)
            logger.info("register model request parameter is: $modelJson")
            modelService.register(modelJson)
        } catch (e: Exception) {
            e.printStackTrace()
            Error(ErrorCase.BAD_REQUEST.case, "modelJson报文请求参数错误")
        }
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 获取模型信息
     * 注册模型时的json报文
     */
    get("/models") {
        val response = modelService.getAll()
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 获取模型列表
     * 包括正在运行和未运行的，模型的状态依赖于模型状态同步服务，存在着状态不一致的问题
     */
    get("/models/{modelID}") {
        val modelID = call.parameters["modelID"] ?: ""
        logger.info("request parameter is: $modelID")
        val response = modelService.get(modelID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 启动、停止模型
     * url地址中的modelID并不作为实际参数使用，实际使用的是[ModelAction.modelID]作为唯一识别
     */
    post("/models/{modelID}") {
        val response = try {
            val action = call.receive(ModelAction::class)
            logger.info("request parameter model action(start|stop) is: $action")
            when (action.action) {
                "start" -> modelService.start(action.modelID, false)
                "stop" -> modelService.stop(action.modelID)
                else -> Error("", "action should be [start | stop]")
            }
        } catch (e: Exception) {
            e.printStackTrace()
            Error(ErrorCase.BAD_REQUEST.case, "启动|停止model请求参数错误")
        }
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 删除模型
     */
    delete("/models/{modelID}") {
        val modelID = call.parameters["modelID"] ?: ""
        logger.info("request parameter is: $modelID")
        val response = modelService.delete(modelID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 获取模型状态
     * 可能的状态有[RUNNING,STOP,FAILED]，依赖于flink任务的实际运行情况
     */
    get("/models/{modelID}/status") {
        val modelID = call.parameters["modelID"] ?: ""
        logger.info("request parameter is: $modelID")
        val response = modelService.status(modelID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 获取模型的指定runlet的输出数据结构，即算子的中间输出结构
     */
    post("/models/middle") {
        val receive = call.receive(MiddleModelVo::class)
        val resultColumn = modelService.getMiddleResultColumns(receive)
        val (statusCode, res) = handleStatus(resultColumn)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 以调试的方式启动模型
     * 对于调试模型，调试模型自动取消服务会在模型运行一定时间后停止模型。
     * 模型停止的时间并不是完全精确的，因为调试模型自动取消服务是定时检测的，最长延迟不超过1min
     */
    get("/models/{modelID}/debug") {
        val response = try {
            val modelID = call.parameters["modelID"] ?: ""
            logger.info("request parameter is: $modelID")
            modelService.debug(modelID)
        } catch (e: Exception) {
            e.printStackTrace()
            Error(ErrorCase.BAD_REQUEST.case, "请求参数错误")
        }
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 获取指定模型的每个runlet的输出数据条数
     * inlet、outlet无数据输出，因为没有添加redis数据统计算子
     * 对于分流算子，因为其本身并不存在与flink job中，而是通过分流模型过滤数据后回写到kafka中，再通过inlet读取，而inlet的输出条数并未统计，所以分流算子无输出数据条数
     */
    get("/models/{modelID}/metric/redis") {
        val modelID = call.parameters["modelID"] ?: ""
        logger.info("request parameter is: $modelID")
        val response = modelService.metricRedis(modelID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }
}


@KtorExperimentalLocationsAPI
fun Routing.missions() {
    val missionService = MissionServiceImpl(ModelServiceImpl())

    val logger = LoggerFactory.getLogger("ktor.missions")

    // 使用jackson进行数据的序列化、反序列化
    val objectMapper = ObjectMapper().registerKotlinModule()
        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

    /**
     *  提交模型任务
     *  多个模型任务共用同一个模型，多个模型任务通过netty通信的方式下发任务条件
     *  提交模型任务时可能存在flink集群资源不足导致的模型启动未完成，netty通信通道未建立导致的提交失败
     *  模型任务提交最大等待间隔为30s，超过时间模型仍未启动将导致上述问题
     */
    put("/missions/{id}") {
        val response = try {
            val request = call.receive(MissionVo::class)
            val missionJson = objectMapper.writeValueAsString(request)
            logger.info("request parameter is: $missionJson")
            missionService.submitMission(missionJson)
        } catch (e: Exception) {
            e.printStackTrace()
            Error(ErrorCase.BAD_REQUEST.case, "请求参数错误")
        }
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     *  提交模型任务
     *  多个模型任务共用同一个模型，多个模型任务通过netty通信的方式下发任务条件
     *  提交模型任务时可能存在flink集群资源不足导致的模型启动未完成，netty通信通道未建立导致的提交失败
     *  模型任务提交最大等待间隔为30s，超过时间模型仍未启动将导致上述问题
     */
    post("/missions/{id}") {
        val response = try {
            val missionID = call.parameters["missionID"] ?: ""
            val mission = call.parameters["mission"] ?: ""
            val startTime = call.parameters["startRunningTime"] ?: ""
            val endTime = call.parameters["endRunningTime"] ?: ""
            val missionJson = objectMapper.writeValueAsString(mission)
            logger.info("request parameter is: $missionJson")
            var response: Any
            val timer = Timer()
            timer.schedule(object : TimerTask() {
                override fun run() {
                    response = missionService.submitMission(missionJson)
                }
            }, Date(startTime))
            timer.schedule(object : TimerTask() {
                override fun run() {
                    response = missionService.deleteMission(missionID)
                }
            }, Date(endTime))
        } catch (e: Exception) {
            e.printStackTrace()
            Error(ErrorCase.BAD_REQUEST.case, "请求参数错误")
        }
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 删除模型任务
     * 通过netty通信通道下发删除模型任务的指定，从模型的条件集合中删除当前的任务
     */
    delete("/missions/{missionID}") {
        val missionID = call.parameters["missionID"] ?: ""
        logger.info("request parameter is: $missionID")
        val response = missionService.deleteMission(missionID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 获取模型任务的信息
     * 返回提交模型任务时的json数据
     */
    get("/missions/{missionID}") {
        val missionID = call.parameters["missionID"] ?: ""
        logger.info("request parameter is: $missionID")
        val response = missionService.getMissionDetail(missionID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 获取模型任务状态
     * 每个模型提交完成后会在flink job中存储当前的所有模型任务ID，通过netty通信通道查询当前的flink job中时所有模型任务ID
     * 如果当前的模型任务ID存在于flink job的模型任务ID集合中，则判定为模型任务正在运行
     */
    get("/missions/{missionID}/status") {
        val missionID = call.parameters["missionID"] ?: ""
        logger.info("request parameter is: $missionID")
        val response = missionService.getMissionStatus(missionID)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }
}

@KtorExperimentalLocationsAPI
fun Routing.functors() {
    val functorService = FunctorServiceImpl()

    val logger = LoggerFactory.getLogger("ktor.functors")

    /**
     * 注册算子
     * 自定义算子根据算子类型需要实现指定的接口
     * dataflow - DataflowFunctor::class.java,
     * scalar - ScalarFunctor::class.java,
     * rule - RuleFunctor::class.java,
     * inlet - InletFunctor::class.java,
     * outlet - OutletFunctor::class.java
     * 当算子类型为dataflow、scalar时，会对functor schema进行校验，schema需要按照指定的格式传递
     * dataflow - [com.datiip.rt.schema.dataflow.DataflowSchema]
     * scalar - [com.datiip.rt.schema.scalar.ScalarSchema]
     */
    put("/functors/{functorName}") {
        val response = try {
            val functorName = call.parameters["functorName"] ?: ""
            val multipart = call.receiveMultipart()
            logger.info("request parameter is: $functorName")
            val functor = FunctorEntity()
            var fileName = ""
            var fileData = byteArrayOf()
            var isUploadFile = true
            multipart.forEachPart {
                when (it.name) {
                    "engName" -> {
                        functor.engName = (it as PartData.FormItem).value
                    }
                    "type" -> {
                        functor.type = (it as PartData.FormItem).value
                    }
                    "chName" -> {
                        functor.chName = (it as PartData.FormItem).value
                    }
                    "className" -> {
                        functor.className = (it as PartData.FormItem).value
                    }
                    "description" -> {
                        functor.description = (it as PartData.FormItem).value
                    }
                    "functorSchema" -> {
                        functor.functorSchema = (it as PartData.FormItem).value
                    }
                    "jarFile" -> {
                        if (it is PartData.FileItem) {
                            fileName = it.originalFileName ?: "$functorName.jar"
                            val input = it.provider.invoke()
                            fileData = input.readBytes()
                        } else {
                            isUploadFile = false
                            //throw IllegalArgumentException("form data [jarFile] should be file type.")
                        }
                    }
                }
            }
            functorService.registerFunctor(functor, fileName, fileData, isUploadFile)
        } catch (e: Exception) {
            e.printStackTrace()
            Error(ErrorCase.BAD_REQUEST.case, "请求参数错误")
        }
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 校验算子
     * 自定义算子根据算子类型需要实现指定的接口
     * dataflow - DataflowFunctor::class.java,
     * scalar - ScalarFunctor::class.java,
     * rule - RuleFunctor::class.java,
     * inlet - InletFunctor::class.java,
     * outlet - OutletFunctor::class.java
     * 当算子类型为dataflow、scalar时，会对functor schema进行校验，schema需要按照指定的格式传递
     * dataflow - [com.datiip.rt.schema.dataflow.DataflowSchema]
     * scalar - [com.datiip.rt.schema.scalar.ScalarSchema]
     */
    put("/functors/check/{functorName}") {
        val response = try {
            val functorName = call.parameters["functorName"] ?: ""
            val multipart = call.receiveMultipart()
            logger.info("request parameter is: $functorName")
            val functor = FunctorEntity()
            var fileName = ""
            var fileData = byteArrayOf()
            var isUploadFile = true
            multipart.forEachPart {
                when (it.name) {
                    "engName" -> {
                        functor.engName = (it as PartData.FormItem).value
                    }
                    "type" -> {
                        functor.type = (it as PartData.FormItem).value
                    }
                    "chName" -> {
                        functor.chName = (it as PartData.FormItem).value
                    }
                    "className" -> {
                        functor.className = (it as PartData.FormItem).value
                    }
                    "description" -> {
                        functor.description = (it as PartData.FormItem).value
                    }
                    "functorSchema" -> {
                        functor.functorSchema = (it as PartData.FormItem).value
                    }
                    "jarFile" -> {
                        if (it is PartData.FileItem) {
                            fileName = it.originalFileName ?: "$functorName.jar"
                            val input = it.provider.invoke()
                            fileData = input.readBytes()
                        } else {
                            isUploadFile = false
                            //throw IllegalArgumentException("form data [jarFile] should be file type.")
                        }
                    }
                }
            }
            functorService.checkFunctor(functor, fileName, fileData, isUploadFile)
        } catch (e: Exception) {
            e.printStackTrace()
            Error(ErrorCase.BAD_REQUEST.case, "请求参数错误")
        }
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 获取算子列表
     * 只有functor_visible为1的算子才对外可见
     */
    get("/functors") {
        val functorType = call.parameters["functorType"] ?: ""
        logger.info("request parameter is: $functorType")
        val response = functorService.getFunctorsByFunctorType(functorType)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 根据engName和type获取算子信息
     * 只有functor_visible为1的算子才对外可见
     */
    get("/functors/get/{functorType}/{functorName}") {
        val functorName = call.parameters["functorName"] ?: ""
        val functorType = call.parameters["functorType"] ?: ""
        logger.info("request parameter is: functorName: $functorName, functorType: $functorType")
        val response = functorService.getFunctorsByFunctorTypeAndName(functorType, functorName)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 获取算子信息
     * 查询算子注册时的schema描述信息
     */
    get("/functors/{functorName}") {
        val functorName = call.parameters["functorName"] ?: ""
        logger.info("request parameter is: $functorName")
        val response = functorService.getFunctorsByFunctorName(functorName)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }

    /**
     * 删除算子
     * 算子删除时将会卸载对应的算子class及其相关联的classloader，后续算子将不可用
     * @param isDeleteFile 是否删除文件 1删除 0保留
     */
    delete("/functors/{type}/{functorName}/{isDeleteFile}") {
        val functorName = call.parameters["functorName"] ?: ""
        val type = call.parameters["type"] ?: ""
        val isDeleteFile = call.parameters["isDeleteFile"] ?: ""
        logger.info("request parameter is: $functorName")
        val response = functorService.deleteFunctor(functorName, type, isDeleteFile)
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }
}

@KtorExperimentalLocationsAPI
fun Routing.cmp() {

    val logger = LoggerFactory.getLogger("ktor.FIflink")
    val flinkMetricsServiceImpl = FlinkMetricsServiceImpl()

    //参数modelID 为必填
    get("/cmp/job/info/{modelID}") {
        val modelID = call.parameters["modelID"] ?: ""
        logger.info("request parameter is: $modelID")
        val jobInfoByJobId = flinkMetricsServiceImpl.getJobInfoByJobId(modelID)
        logger.info("response is: $jobInfoByJobId")
        call.respond(jobInfoByJobId)
    }

    get("/flink/job/resource/{modelID}") {
        val modelID = call.parameters["modelID"]!!
        logger.info("request parameter is: $modelID")
        val resourceInfoByJobId = flinkMetricsServiceImpl.getResourceInfoByJobId(modelID)
        logger.info("response is: $resourceInfoByJobId")
        call.respond(resourceInfoByJobId)
    }

    get("/flink/job/plan/{modelID}") {
        val modelID = call.parameters["modelID"]!!
        logger.info("request parameter is: $modelID")
        val jobPlanByJobId = flinkMetricsServiceImpl.getJobPlanByJobId(modelID)
        logger.info("response is: $jobPlanByJobId")
        call.respond(jobPlanByJobId)
    }

    get("/flink/job/checkpoint/{modelID}") {
        val modelID = call.parameters["modelID"]!!
        logger.info("request parameter is: $modelID")
        val checkpointByJobId = flinkMetricsServiceImpl.getCheckpointByJobId(modelID)
        logger.info("response is: $checkpointByJobId")
        call.respond(checkpointByJobId)
    }

    get("/flink/job/exceptions/{modelID}") {
        val modelID = call.parameters["modelID"]!!
        logger.info("request parameter is: $modelID")
        val exceptionsByJobId = flinkMetricsServiceImpl.getExceptionsByJobId(modelID)
        logger.info("response is: $exceptionsByJobId")
        call.respond(exceptionsByJobId)
    }

    get("/flink/job/backpressure/{modelID}") {
        val modelID = call.parameters["modelID"]!!
        logger.info("request parameter is: $modelID")
        val backrestByJobId = flinkMetricsServiceImpl.getBackpressureByJobId(modelID)
        logger.info("response is: ${backrestByJobId.result}")
        call.respond(backrestByJobId)
    }

    get("/cmp/job/logs/{modelID}/{page}/{pageSize}/{queryword}/{level}/{orderby}") {
        val modelID = call.parameters["modelID"]!!
        val page = call.parameters["page"]!!.toInt()
        val pageSize = call.parameters["pageSize"]!!.toInt()
        val queryword = call.parameters["queryword"] ?: ""
        val level = call.parameters["level"]!!
        val orderby = call.parameters["orderby"]!!.toInt()
        logger.info("request parameter is: $modelID")
        logger.info("request parameter is: $page")
        logger.info("request parameter is: $pageSize")
        logger.info("request parameter is: $queryword")
        logger.info("request parameter is: $level")
        logger.info("request parameter is: $orderby")
        val jobLogs = flinkMetricsServiceImpl.getJobLogs(modelID, page, pageSize, queryword, level, orderby)
        logger.info("response is: $jobLogs")
        call.respond(jobLogs)
    }

    get("/cmp/flink/job/resource/trend/{modelID}/{interval}/{record}") {
        val modelID = call.parameters["modelID"]!!
        val interval = call.parameters["interval"]!!.toInt()
        val record = call.parameters["record"]!!.toInt()
        logger.info("request parameter is: $modelID")
        logger.info("request parameter is: $interval")
        logger.info("request parameter is: $record")
        val jobResourceTrend = flinkMetricsServiceImpl.getJobResourceTrend(modelID, interval, record)
        logger.info("response is: $jobResourceTrend")
        call.respond(jobResourceTrend)
    }

    get("/cmp/flink/job/business/trend/{modelID}/{taskId}/{interval}/{record}") {
        val modelID = call.parameters["modelID"]!!
        val taskId = call.parameters["taskId"]!!
        val interval = call.parameters["interval"]!!.toInt()
        val record = call.parameters["record"]!!.toInt()
        logger.info("request parameter is: $modelID")
        logger.info("request parameter is: $taskId")
        logger.info("request parameter is: $interval")
        logger.info("request parameter is: $record")
        val jobBusinessTrend = flinkMetricsServiceImpl.getJobBusinessTrend(modelID, taskId, interval, record)
        logger.info("response is: $jobBusinessTrend")
        call.respond(jobBusinessTrend)
    }

}
/*
@KtorExperimentalLocationsAPI
fun Routing.sql() {

    val sqlServiceImpl = SqlServiceImpl()

    val logger = LoggerFactory.getLogger("ktor.missions")

    // 使用jackson进行数据的序列化、反序列化
    val objectMapper = ObjectMapper().registerKotlinModule()
        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

    put("/sql/{id}") {
        val response = try {
            val receive = call.receive(ModelVo::class)
            val modelJson = objectMapper.writeValueAsString(receive)
            logger.info("register model request parameter is: $modelJson")
            sqlServiceImpl.start(modelJson)
        } catch (e: Exception) {
            e.printStackTrace()
            Error(ErrorCase.BAD_REQUEST.case, "modelJson报文请求参数错误")
        }
        val (statusCode, res) = handleStatus(response)
        logger.info("response is: $res")
        call.respond(statusCode, res)
    }
}*/
