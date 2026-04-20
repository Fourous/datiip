/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All right reserved.
 ******************************************************************************/

package com.datiip.rt.service.impl


import com.datiip.rt.common.async.Action
import com.datiip.rt.common.async.ModelMessage
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.config.ApplicationConfig.diversionModelID
import com.datiip.rt.common.config.ApplicationConfig.loaderModelID
import com.datiip.rt.common.config.ApplicationConfig.redisConfig
import com.datiip.rt.common.config.ApplicationConfig.redisMetricKeyPrefix
import com.datiip.rt.common.env.Container.JOB_CHANNEL_CONTAINER
import com.datiip.rt.common.env.Container.MODEL_MESSAGE_QUEUE
import com.datiip.rt.core.CancelDebugModelScheduleTask
import com.datiip.rt.core.DebugJobHandler
import com.datiip.rt.core.MiddleModelJobHandler
import com.datiip.rt.core.ModelJobHandler
import com.datiip.rt.core.PerYarnSessionJobMgr
import com.datiip.rt.core.RegisterJobHandler
import com.datiip.rt.core.StandaloneJobMgr
import com.datiip.rt.core.SystemJobHandler
import com.datiip.rt.core.YarnSessionJobMgr
import com.datiip.rt.dao.MissionDao
import com.datiip.rt.dao.ModelDao
import com.datiip.rt.dao.YarnSessionDao
import com.datiip.rt.entity.MissionEntity
import com.datiip.rt.entity.ModelEntity
import com.datiip.rt.entity.YarnSessionEntity
import com.datiip.rt.service.ModelService
import com.datiip.rt.util.Netty
import com.datiip.rt.vo.request.MiddleModelVo
import com.datiip.rt.vo.request.ModelVo
import com.datiip.rt.vo.response.Error
import com.datiip.rt.vo.response.ErrorCase
import com.datiip.rt.vo.response.MissionState
import com.datiip.rt.vo.response.MissionStatus
import com.datiip.rt.vo.response.ModelInfo
import com.datiip.rt.vo.response.ModelState
import com.datiip.rt.vo.response.ModelStatus
import com.datiip.rt.vo.response.Response
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.client.deployment.ClusterRetrieveException
import org.apache.flink.runtime.rest.util.RestClientException
import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus
import org.redisson.Redisson
import org.redisson.api.RedissonClient
import org.slf4j.LoggerFactory
import java.util.*
import java.util.concurrent.TimeUnit

/**
 * 模型管理服务
 *
 * created by Xiao Zeng on 2020/4/2
 */
class ModelServiceImpl : ModelService {

    private val logger = LoggerFactory.getLogger(ModelServiceImpl::class.java)

    private val missionService = MissionServiceImpl(this)

    override fun register(modelJson: String): Any {
        return try {
            // 此处考虑更改方法参数，减少依次json string到ModelVo的转换过程
            val objectMapper = ObjectMapper().registerKotlinModule()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            val model = objectMapper.readValue(modelJson, ModelVo::class.java)
            // 构建jobGraph
            RegisterJobHandler(model).invoke()
            // 查询任务状态，如果任务处于运行状态，返回错误信息
            // 模型不存在、模型未在运行的情况下才能对模型进行修改
            val modelState = status(model.id)
            if (modelState is ModelState && modelState.status == ModelStatus.RUNNING) {
                Error(ErrorCase.IS_RUNNING.case, "model is running, should stop it before update.")
            } else {
                val perParam = objectMapper.writeValueAsString(model.perParams)
                ModelDao.insertOrUpdate(
                    model.id,
                    model.name,
                    model.parallelism,
                    model.macroJson,
                    modelJson,
                    perParam
                )
                Response.OK
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "model register exceptionally, ${e.message}")
        }
    }

    override fun getAll(): Any {
        return try {
            // 查询所有模型对应的模型任务数量
            val allMissionCount = missionService.getAllMissionCount()
            // 查询模型的列表，并关联模型任务数量
            ModelDao.getAll().asSequence().map {
                ModelInfo(
                    it.modelID,
                    it.modelName ?: "",
                    allMissionCount[it.modelID] ?: 0,
                    ModelStatus.valueOf(it.modelStatus
                        ?: ModelStatus.CREATED.name)
                )
            }.toList()
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "can not get model list, ${e.message}")
        }
    }

    override fun get(modelID: String): Any {
        return try {
            val res = ModelDao.get(modelID)
            if (res == null) {
                Response.NOT_FOUND
            } else {
                // 将json格式的string转成map，便于页面查看
                val objectMapper = ObjectMapper().registerKotlinModule()
                    .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                val model: Map<String, Any> = if (!res.modelJson.isNullOrEmpty()) {
                    objectMapper.readValue(res.modelJson!!)
                } else {
                    mapOf()
                }
                model
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "get model detail exceptionally, ${e.message}")
        }
    }

    @Suppress("UNCHECKED_CAST")
    override fun start(modelID: String, system: Boolean): Any {
        return try {
            val res = ModelDao.get(modelID)
            val sessionEntity = YarnSessionDao.get(modelID)
            // 模型启动的条件：
            //      1、数据库存在模型记录，且模型json不为空
            //      2、模型不是运行状态
            when {
                res == null -> {
                    Response.NOT_FOUND
                }
                res.modelJson.isNullOrEmpty() -> {
                    Error(ErrorCase.ERROR.case, "empty model json.")
                }
                else -> {
                    val modelState = status(modelID)
                    if (sessionEntity != null && modelState is ModelState && modelState.status.name != ModelStatus.RUNNING.name) {
                        //先kill,再删记录,防止获取数据库空指针
                        when (ApplicationConfig.flinkDevelopMod) {
                            "yarn-session" -> YarnSessionJobMgr()
                            //根据model获取 address  port  rest.port  applicationId 来停止对应模型，同时删除对应applicationId
                            "per-job" -> PerYarnSessionJobMgr(modelID)
                            else -> StandaloneJobMgr()
                        }.use { jobMgr ->
                            //window环境下找不到HzCluster,UnknownHostException: HzCluster
                            jobMgr.killCluster()
                            jobMgr.shutdown()
                        }
                        //modelStatus为canceled或者failed 删除yarn_session_info表中的该modelID记录
                        logger.info("===========start model=====delete from tb_yarn_session_info where modelID = $modelID!========")
                        YarnSessionDao.delete(modelID)
                    }
                    val objectMapper = ObjectMapper().registerKotlinModule()
                        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    logger.info("diversion or loader-------------------${res.modelJson}")
                    val model = objectMapper.readValue(res.modelJson, ModelVo::class.java)
                    if (modelState is ModelState && modelState.status == ModelStatus.RUNNING) {
                        Error(ErrorCase.IS_RUNNING.case, "model is running, should not run repeated.")
                    } else if (system) {
                        // 系统模型启动
                        SystemJobHandler(model).invoke()
                    } else {
                        // 普通模型启动，也可考虑将调试模型的启动移到此处
                        ModelJobHandler(model).invoke()
                    }
                }
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            MODEL_MESSAGE_QUEUE.put(ModelMessage(modelID, Action.START))
            Error(ErrorCase.ERROR.case, "start flink job exceptionally, ${e.message}")
        }
    }

    override fun stop(modelID: String): Any {
        return try {
            val res = ModelDao.get(modelID)
            val sessionEntity = YarnSessionDao.get(modelID)
            // 模型停止的条件：
            //      1、数据库存在模型信息记录
            //      2、模型的flink job id存在
            //      3、模型正在运行状态
            //      4、yarn_session_info存在该modelID记录
            when {
                res == null -> {
                    Response.NOT_FOUND
                }
                res.jobID.isNullOrEmpty() -> {
                    Error(ErrorCase.NOT_RUNNING.case, "model is not running.")
                }
                sessionEntity == null -> {
                    Error(ErrorCase.ERROR.case, "yarn session does not start.")
                }
                res.modelStatus != ModelStatus.RUNNING.name -> {
                    Error(ErrorCase.NOT_RUNNING.case, "model is not running.")
                }
                else -> {
                    val objectMapper = ObjectMapper().registerKotlinModule()
                        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    //val model = objectMapper.readValue(res.modelJson, ModelVo::class.java)
                    when (ApplicationConfig.flinkDevelopMod) {
                        "yarn-session" -> YarnSessionJobMgr()
                        //根据model获取 address  port  rest.port  applicationId 来停止对应模型，同时删除对应applicationId
                        "per-job" -> PerYarnSessionJobMgr(modelID)
                        else -> StandaloneJobMgr()
                    }.use { jobMgr ->
                        jobMgr.cancelJob(res.jobID!!)
                        JOB_CHANNEL_CONTAINER.remove(modelID)
                        if (modelID != diversionModelID && modelID != loaderModelID) {
                            // 删除发送给loader的metadata信息
                            val loaderMessage: MutableMap<String, Any> = mutableMapOf()
                            loaderMessage["id"] = modelID
                            loaderMessage["option"] = "unRegister"
                            Netty.sendMessage(loaderModelID, objectMapper.writeValueAsString(loaderMessage))
                            res.missionList?.forEach {
                                missionService.deleteMission(it.missionID)
                            }
                        }
                        ModelDao.updateStatus(modelID, "", ModelStatus.CANCELED.name)
                        //删除yarn_session_info表中的该modelID记录
                        YarnSessionDao.delete(modelID)
                        Response.OK
                    }
                }
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "stop flink job exceptionally, ${e.message}")
        }
    }

    override fun delete(modelID: String): Any {
        return try {
            // 模型删除的条件：
            //      1、模型数据记录存在
            //      2、模型不是运行状态
            when (ModelDao.get(modelID)) {
                null -> {
                    Response.NOT_FOUND
                }
                else -> {
                    val modelState = status(modelID)
                    if (modelState is ModelState && modelState.status == ModelStatus.RUNNING) {
                        Error(ErrorCase.IS_RUNNING.case, "model is running, should stop it before delete")
                    } else {
                        ModelDao.delete(modelID)
                        Response.OK
                    }
                }
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "delete model information exceptionally, ${e.message}")
        }
    }

    override fun status(modelID: String): Any {
        var res: ModelEntity? = null
        var sessionEntity: YarnSessionEntity? = null
        return try {
            // 模型状态查询：
            //      1、数据库存在模型记录
            //      2、模型的flink job id存在
            //      3、applicationId 不为空
            res = ModelDao.get(modelID)
            sessionEntity = YarnSessionDao.get(modelID)
            when {
                res == null -> {
                    Response.NOT_FOUND
                }
                res.jobID.isNullOrEmpty() -> {
                    ModelState(
                        res.modelID,
                        res.modelName ?: "",
                        ModelStatus.valueOf(res.modelStatus ?: ModelStatus.CREATED.name),
                        "get job status successfully.",
                        listOf()
                    )
                }
                res.applicationId.isNullOrBlank() || sessionEntity == null -> {
                    ModelState(
                        res.modelID,
                        res.modelName ?: "",
                        ModelStatus.valueOf(ModelStatus.CANCELED.name),
                        "get job status successfully.",
                        listOf()
                    )
                }
                else -> {
                    /*val objectMapper = ObjectMapper().registerKotlinModule()
                        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    val model = objectMapper.readValue(res.modelJson, ModelVo::class.java)*/
                    when (ApplicationConfig.flinkDevelopMod) {
                        "yarn-session" -> YarnSessionJobMgr()
                        "per-job" -> PerYarnSessionJobMgr(modelID)
                        else -> StandaloneJobMgr()
                    }.use { jobMgr ->
                        val jobStatus = jobMgr.getJobStatus(res.jobID!!)
                        val missionStateList = res.missionList?.map {
                            MissionState(
                                it.missionID,
                                MissionStatus.valueOf(it.missionStatus ?: MissionStatus.RUNNING.name),
                                ""
                            )
                        } ?: emptyList()
                        ModelState(
                            res.modelID,
                            res.modelName ?: "",
                            ModelStatus.valueOf(jobStatus.name),
                            "get job status successfully.",
                            missionStateList
                        )
                    }
                }
            }
        } catch (e: Exception) {
            val rootCause = ExceptionUtils.getRootCause(e)
            // 查询成功，但是集群无此job
            if (rootCause is RestClientException && rootCause.httpResponseStatus == HttpResponseStatus.NOT_FOUND) {
                val missionStateList = res?.missionList?.map {
                    MissionState(
                        it.missionID,
                        MissionStatus.valueOf(it.missionStatus ?: MissionStatus.STOP.name),
                        ""
                    )
                } ?: emptyList()
                ModelState(
                    res!!.modelID,
                    res.modelName ?: "",
                    ModelStatus.valueOf(ModelStatus.CANCELED.name),
                    "no this jobID.",
                    missionStateList
                )
            } else if (rootCause is ClusterRetrieveException) {
                val applicationId = sessionEntity!!.applicationId
                Error(ErrorCase.ERROR.case, "The Yarn application $applicationId doesn't run anymore.Couldn't retrieve Yarn cluster, ${e.message}")
            } else {
                // 由于模型状态定时同步线程，未找到该job时不打印错误日志
                logger.error(ExceptionUtils.getStackTrace(e))
                Error(ErrorCase.ERROR.case, "get flink job status exceptionally, ${e.message}")
            }
        }
    }

    override fun queryMissionsByModelID(modelID: String): List<MissionEntity>? {
        return MissionDao.getMissionsByModelID(modelID)

    }

    override fun cancelJobWhileException(modelID: String) {
        try {
            stop(modelID)
            ModelDao.updateStatus(modelID, "", ModelStatus.FAILED.name)
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            // ignored
        }
    }

    override fun getMiddleResultColumns(middleModelVo: MiddleModelVo): Any {
        return try {
            MiddleModelJobHandler(middleModelVo).getMiddleResultColumns()
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "get middle result columns exceptionally, ${e.message}")
        }
    }

    @Suppress("UNCHECKED_CAST")
    override fun debug(modelID: String): Any {
        return try {
            // 调试模型启动：
            //      1、数据库存在模型记录
            //      2、模型的json描述不为空
            //      3、模型不是在运行状态
            val res = ModelDao.get(modelID)
            val sessionEntity = YarnSessionDao.get(modelID)
            when {
                res == null -> {
                    Response.NOT_FOUND
                }
                res.modelJson.isNullOrEmpty() -> {
                    Error(ErrorCase.ERROR.case, "empty model json.")
                }
                else -> {
                    val modelState = status(modelID)
                    if (sessionEntity != null && modelState is ModelState && modelState.status.name != ModelStatus.RUNNING.name) {
                        //先kill,再删记录,防止获取数据库空指针
                        when (ApplicationConfig.flinkDevelopMod) {
                            "yarn-session" -> YarnSessionJobMgr()
                            //根据model获取 address  port  rest.port  applicationId 来停止对应模型，同时删除对应applicationId
                            "per-job" -> PerYarnSessionJobMgr(modelID)
                            else -> StandaloneJobMgr()
                        }.use { jobMgr ->
                            //window环境下找不到HzCluster,UnknownHostException: HzCluster
                            jobMgr.killCluster()
                            jobMgr.shutdown()
                        }
                        //modelStatus为canceled或者failed 删除yarn_session_info表中的该modelID记录
                        logger.info("====debug model====delete from tb_yarn_session_info where modelID = $modelID!========")
                        YarnSessionDao.delete(modelID)
                    }
                    if (modelState is ModelState && modelState.status == ModelStatus.RUNNING) {
                        Error(ErrorCase.IS_RUNNING.case, "model is running, should not run repeated.")
                    } else {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val model = objectMapper.readValue(res.modelJson, ModelVo::class.java)
                        // 通过调试handler启动模型
                        DebugJobHandler(model).invoke()
                        val expiredTimestamp = System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(10)
                        val expiredDate = Date(expiredTimestamp)
                        logger.info("start debug model successfully, this model will be canceled about $expiredDate")
                        // 添加定时取消调试模型的指令
                        CancelDebugModelScheduleTask.taskQueue.add(CancelDebugModelScheduleTask.CancelDebugModelTask(modelID, expiredTimestamp))
                    }
                }
            }
        } catch (e: Exception) {
            MODEL_MESSAGE_QUEUE.put(ModelMessage(modelID, Action.DEBUG))
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "debug flink job exceptionally, ${e.message}")
        }
    }

    override fun metricRedis(modelID: String): Any {
        var client: RedissonClient? = null
        return try {
            // 连接redis
            client = Redisson.create(redisConfig)
            // 获取metric存储的key
            val metricKey = "${redisMetricKeyPrefix}_${modelID}"
            // 查询redis，获取对应模型的metric统计数据
            // Flink_Metric_modelID  ---> key ---> runlet名称
            //                           value ---> runlet输出的数据条数
            val metric = client.getMap<String, Long>(metricKey)
            metric.readAllMap()
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "get redis metric of model: $modelID, ${e.message}")
        } finally {
            client?.shutdown()
        }
    }
}
