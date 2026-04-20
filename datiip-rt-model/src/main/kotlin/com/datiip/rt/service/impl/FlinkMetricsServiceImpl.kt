package com.datiip.rt.service.impl

import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.config.ApplicationConfig.flinkConfig
import com.datiip.rt.dao.ModelDao
import com.datiip.rt.entity.CheckpointCount
import com.datiip.rt.entity.CheckpointLatest
import com.datiip.rt.entity.CheckpointSummary
import com.datiip.rt.entity.CmpJob
import com.datiip.rt.entity.DagNode
import com.datiip.rt.entity.FlinkBackpressure
import com.datiip.rt.entity.FlinkCheckpoint
import com.datiip.rt.entity.FlinkExceptions
import com.datiip.rt.entity.FlinkPlan
import com.datiip.rt.entity.FlinkResourcInfo
import com.datiip.rt.entity.LogInfo
import com.datiip.rt.entity.Subtask
import com.datiip.rt.service.FlinkMetricsService
import com.datiip.rt.util.HttpClient
import com.datiip.rt.vo.response.ModelStatus
import com.datiip.rt.vo.response.Msg
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.slf4j.LoggerFactory
import java.text.SimpleDateFormat

/**
 * created by YuKang Hu on 2021/1/20
 */
class FlinkMetricsServiceImpl : FlinkMetricsService {

    private val logger = LoggerFactory.getLogger(FlinkMetricsServiceImpl::class.java)
    val objectMapper: ObjectMapper = ObjectMapper().registerKotlinModule()
        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
    private val ip = flinkConfig.getString("rest.address", "12.14.147.213")
    private val port = flinkConfig.getInteger("rest.port", 41072)
    private val df = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")

    override fun getJobInfoByJobId(modelID: String): Msg<CmpJob> {
        return try {
            when (val modelEntity = ModelDao.get(modelID)) {
                null -> {
                    Msg.error("没有获取到数据库中对应模型信息!")
                }
                else -> {
                    val modelStatus = modelEntity.modelStatus!!
                    val jobID = modelEntity.jobID!!
                    val modelName = modelEntity.modelName!!
                    val createTime = modelEntity.createTime!!
                    val updateTime = modelEntity.updateTime!!
                    val createUser = modelEntity.createUser ?: ""
                    val jobStatus = when (modelStatus) {
                        ModelStatus.RUNNING.name -> {
                            "1"
                        }
                        ModelStatus.CANCELED.name -> {
                            "4"
                        }
                        ModelStatus.FAILED.name -> {
                            "5"
                        }
                        else -> {
                            "0"
                        }
                    }
                    val submitStatus = when (modelStatus) {
                        ModelStatus.RUNNING.name -> {
                            "2"
                        }
                        ModelStatus.FAILED.name -> {
                            "3"
                        }
                        else -> {
                            "0"
                        }
                    }
                    val finalStatus = when (modelStatus) {
                        ModelStatus.RUNNING.name -> {
                            "1"
                        }
                        ModelStatus.FAILED.name -> {
                            "2"
                        }
                        else -> {
                            "0"
                        }
                    }
                    val cmpJob = CmpJob().apply {
                        this.jobId = jobID
                        this.appId = ApplicationConfig.flinkApplicationID
                        this.jobName = modelName
                        this.jobDes = modelName
                        this.typeId = "Flink"
                        this.createTime = createTime
                        this.updateTime = updateTime
                        this.submitTime = createTime
                        this.createUser = createUser
                        this.updateUser = createUser
                        this.approveState = ""//暂未审批，无数据
                        this.jobStatus = jobStatus
                        this.missionId = modelID
                        this.submitStatus = submitStatus
                        this.finalStatus = finalStatus
                        this.jobType = "1"
                        this.packageType = "jar"
                        this.startTime = createTime
                        this.execType = "1"
                    }
                    Msg.success(cmpJob)
                }
            }
        } catch (e: Exception) {
            logger.error("获取作业信息异常!$e")
            Msg.error("获取作业信息异常！")
        }

    }


    override fun getResourceInfoByJobId(modelID: String): Msg<FlinkResourcInfo> {
        return try {
            val flinkResourcInfo = FlinkResourcInfo().apply {
                this.total = 0.0
                this.allocated = 0.0
                this.used = 0.0
                this.available = 0.0
            }
            Msg.success(flinkResourcInfo)
        } catch (e: Exception) {
            logger.error("获取FI资源算力信息异常!$e")
            Msg.error("获取FI资源算力信息异常！")
        }
    }


    override fun getJobPlanByJobId(modelID: String): Msg<FlinkPlan> {
        return try {
            when (val modelEntity = ModelDao.get(modelID)) {
                null -> {
                    Msg.error("没有获取到数据库中对应模型信息!")
                }
                else -> {
                    val jobID = modelEntity.jobID!!
                    val url = "http://$ip:$port/jobs/$jobID"
                    val result = HttpClient.get(url)
                        ?: throw RuntimeException("get job information from flink server exceptionally.")
                    val objectNode = objectMapper.readValue(result, ObjectNode::class.java)
                    logger.info("job json:$objectNode")
                    val jobPlan = objectNode["plan"]
                    val jid = (jobPlan["jid"] as TextNode).textValue()
                    val jobName = (jobPlan["name"] as TextNode).textValue()
                    val nodes = jobPlan["nodes"] as ArrayNode
                    val nodeList = nodes.map {
                        val description = (it["description"] as TextNode).textValue()
                        val magnitudeId = (it["id"] as TextNode).textValue()
                        val operator = (it["operator"] as TextNode).textValue()
                        val operatorStrategy = (it["operator_strategy"] as TextNode).textValue()
                        val optimizerProperties = it["optimizer_properties"] as ObjectNode
                        val parallelism = it["parallelism"].intValue()
                        val inputs = if (it.hasNonNull("inputs")) it["inputs"] as ArrayNode else null
                        val inputList = inputs?.map { it1 ->
                            val dagInfo = mutableMapOf<String, Any>()
                            val exchange = (it1["exchange"] as TextNode).textValue()
                            val id = (it1["id"] as TextNode).textValue()
                            val num = it1["num"].intValue()
                            val shipStrategy = (it1["ship_strategy"] as TextNode).textValue()
                            dagInfo["exchange"] = exchange
                            dagInfo["id"] = id
                            dagInfo["num"] = num
                            dagInfo["shipStrategy"] = shipStrategy
                            dagInfo
                        }
                        DagNode().apply {
                            this.description = description
                            this.magnitudeId = magnitudeId
                            this.operator = operator
                            this.operatorStrategy = operatorStrategy
                            this.optimizerProperties = optimizerProperties.toString()
                            this.parallelism = parallelism
                            this.inputNodes = inputList
                        }
                    }
                    val flinkPlan = FlinkPlan().apply {
                        this.jid = jid
                        this.name = jobName
                        this.nodes = nodeList
                    }
                    Msg.success(flinkPlan)
                }
            }
        } catch (e: Exception) {
            logger.error("获取作业执行计划信息异常!$e")
            Msg.error("获取作业执行计划信息异常！")
        }
    }

    override fun getCheckpointByJobId(modelID: String): Msg<FlinkCheckpoint> {
        return try {
            when (val modelEntity = ModelDao.get(modelID)) {
                null -> {
                    Msg.error("没有获取到数据库中对应模型信息!")
                }
                else -> {
                    val jobID = modelEntity.jobID!!
                    val url = "http://$ip:$port/jobs/$jobID/checkpoints"
                    val result = HttpClient.get(url)
                        ?: throw RuntimeException("get job checkpoints information from flink server exceptionally.")
                    val objectNode = objectMapper.readValue(result, ObjectNode::class.java)
                    logger.info("job json:$objectNode")
                    val history = (objectNode["history"] as ArrayNode?)?.map { (it as TextNode).textValue() }
                        ?: emptyList()
                    val countsNode = objectNode["counts"]
                    val countsCompleted = countsNode["completed"].intValue()
                    val countsFailed = countsNode["failed"].intValue()
                    val inProgress = countsNode["in_progress"].intValue()
                    val countsRestored = countsNode["restored"].intValue()
                    val countsTotal = countsNode["total"].intValue()
                    val checkpointCount = CheckpointCount().apply {
                        this.countsCompleted = countsCompleted
                        this.countsFailed = countsFailed
                        this.countsRestored = countsRestored
                        this.countsTotal = countsTotal
                        this.inProgress = inProgress
                    }
                    val latestNode = objectNode["latest"]
                    val latestCompleted = if (latestNode["completed"].isNull) null else latestNode["completed"].intValue()
                    val latestFailed = if (latestNode["failed"].isNull) null else latestNode["failed"].intValue()
                    val latestRestored = if (latestNode["restored"].isNull) null else latestNode["restored"].intValue()
                    val latestSavepoint = if (latestNode["savepoint"].isNull) null else latestNode["savepoint"].intValue()
                    val checkpointLatest = CheckpointLatest().apply {
                        this.latestCompleted = latestCompleted
                        this.latestFailed = latestFailed
                        this.latestRestored = latestRestored
                        this.latestSavepoint = latestSavepoint
                    }
                    val alignmentBufferedM = mutableMapOf<String, Int>()
                    val endToEndDurationM = mutableMapOf<String, Int>()
                    val stateSizeM = mutableMapOf<String, Int>()
                    val summaryNode = objectNode["summary"]
                    val alignmentBuffered = summaryNode["alignment_buffered"]
                    val alignmentBufferedMax = alignmentBuffered["max"].intValue()
                    val alignmentBufferedMin = alignmentBuffered["min"].intValue()
                    val alignmentBufferedAvg = alignmentBuffered["avg"].intValue()
                    alignmentBufferedM["max"] = alignmentBufferedMax
                    alignmentBufferedM["min"] = alignmentBufferedMin
                    alignmentBufferedM["avg"] = alignmentBufferedAvg
                    val endToEndDuration = summaryNode["end_to_end_duration"]
                    val endToEndDurationMax = endToEndDuration["max"].intValue()
                    val endToEndDurationMin = endToEndDuration["min"].intValue()
                    val endToEndDurationAvg = endToEndDuration["avg"].intValue()
                    endToEndDurationM["max"] = endToEndDurationMax
                    endToEndDurationM["min"] = endToEndDurationMin
                    endToEndDurationM["avg"] = endToEndDurationAvg
                    val stateSize = summaryNode["state_size"]
                    val stateSizeMax = stateSize["max"].intValue()
                    val stateSizeMin = stateSize["min"].intValue()
                    val stateSizeAvg = stateSize["avg"].intValue()
                    stateSizeM["max"] = stateSizeMax
                    stateSizeM["min"] = stateSizeMin
                    stateSizeM["avg"] = stateSizeAvg
                    val checkpointSummary = CheckpointSummary().apply {
                        this.alignmentBuffered = alignmentBufferedM
                        this.endToEndDuration = endToEndDurationM
                        this.stateSize = stateSizeM
                    }
                    val flinkCheckpoint = FlinkCheckpoint().apply {
                        this.history = history
                        this.counts = checkpointCount
                        this.latest = checkpointLatest
                        this.summary = checkpointSummary
                    }

                    Msg.success(flinkCheckpoint)
                }
            }
        } catch (e: Exception) {
            logger.error("获取作业检查点异常!$e")
            Msg.error("获取作业检查点异常！")
        }

    }

    override fun getExceptionsByJobId(modelID: String): Msg<FlinkExceptions?> {
        return try {
            when (val modelEntity = ModelDao.get(modelID)) {
                null -> {
                    Msg.error("没有获取到数据库中对应模型信息!")
                }
                else -> {
                    val jobID = modelEntity.jobID!!
                    val url = "http://$ip:$port/jobs/$jobID/exceptions"
                    val result = HttpClient.get(url)
                        ?: throw RuntimeException("get job exceptions information from flink server exceptionally.")
                    val objectNode = objectMapper.readValue(result, ObjectNode::class.java)
                    logger.info("job json:$objectNode")
                    val allExceptions = (objectNode["all-exceptions"] as ArrayNode?)?.map { (it as TextNode).textValue() }
                    val rootException = if (objectNode["root-exception"].isNull) null else (objectNode["root-exception"] as TextNode).textValue()
                    val timestamp = if (objectNode["timestamp"].isNull) null else objectNode["timestamp"].longValue()
                    val truncated = objectNode["truncated"].booleanValue()
                    val flinkExceptions = FlinkExceptions().apply {
                        this.allExceptions = allExceptions
                        this.rootException = rootException
                        this.timestamp = timestamp
                        this.truncated = truncated
                    }
                    Msg.success(flinkExceptions)
                }
            }
        } catch (e: Exception) {
            logger.error("获取作业异常信息异常!$e")
            Msg.error("获取作业异常信息异常！")
        }
    }

    override fun getBackpressureByJobId(modelID: String): Msg<Map<String, FlinkBackpressure>> {
        val flinkBackpressureM = mutableMapOf<String, FlinkBackpressure>()
        return try {
            when (val modelEntity = ModelDao.get(modelID)) {
                null -> {
                    Msg.error("没有获取到数据库中对应模型信息!")
                }
                else -> {
                    val jobID = modelEntity.jobID!!
                    val url = "http://$ip:$port/jobs/$jobID"
                    val result = HttpClient.get(url)
                        ?: throw RuntimeException("get job information from flink server exceptionally.")
                    val objectNode = objectMapper.readValue(result, ObjectNode::class.java)
                    logger.info("job json:$objectNode")
                    val vertices = objectNode["vertices"] as ArrayNode
                    vertices.forEach {
                        val id = (it["id"] as TextNode).textValue()
                        var status = ""
                        while (status == "deprecated" || status.isEmpty()) {
                            val backpressureUrl = "http://$ip:$port/jobs/$jobID/vertices/$id/backpressure"
                            val backpressureResult = HttpClient.get(backpressureUrl)
                                ?: throw RuntimeException("get backpressure information from flink server exceptionally.")
                            val backpressureObjectNode = objectMapper.readValue(backpressureResult, ObjectNode::class.java)
                            logger.info("job backpressure json:$backpressureObjectNode")
                            status = (backpressureObjectNode["status"] as TextNode).textValue()
                            if (status == "ok") {
                                val backpressureLevel = (backpressureObjectNode["backpressure-level"] as TextNode).textValue()
                                val endTimestamp = backpressureObjectNode["end-timestamp"].longValue()
                                val subtasks = backpressureObjectNode["subtasks"] as ArrayNode
                                val subtasklist = subtasks.map { it1 ->
                                    val subtaskBackpressureLevel = (it1["backpressure-level"] as TextNode).textValue()
                                    val ratio = it1["ratio"].doubleValue()
                                    val subtask = it1["subtask"].intValue()
                                    Subtask().apply {
                                        this.backpressureLevel = subtaskBackpressureLevel
                                        this.ratio = ratio
                                        this.subtask = subtask
                                    }
                                }
                                val flinkBackpressure = FlinkBackpressure().apply {
                                    this.backpressureLevel = backpressureLevel
                                    this.endTimestamp = endTimestamp
                                    this.status = status
                                    this.subtasks = subtasklist
                                }
                                flinkBackpressureM[id] = flinkBackpressure
                            }
                        }
                    }
                    Msg.success(flinkBackpressureM)
                }
            }
        } catch (e: Exception) {
            logger.error("获取作业背压信息异常!$e")
            Msg.error("获取作业背压信息异常！")
        }
    }

    override fun getJobLogs(modelID: String, page: Int, pageSize: Int, queryword: String?, level: String, orderby: Int): Msg<LogInfo> {
        val taskManagerId = ""
        return try {
            val url = "http://$ip:$port/taskmanagers/$taskManagerId/log"
            val result = HttpClient.get(url)
                ?: throw RuntimeException("get logs from flink server exceptionally.")
            val objectNode = objectMapper.readValue(result, ObjectNode::class.java)
            logger.info("job json:$objectNode")



            Msg.success()
        } catch (e: Exception) {
            logger.error("获取任务日志信息异常!$e")
            Msg.error("获取任务日志信息异常！")
        }
    }

    override fun getJobResourceTrend(modelID: String, interval: Int, record: Int): Msg<Map<String, List<Long>>?> {
        return try {
            when (val modelEntity = ModelDao.get(modelID)) {
                null -> {
                    Msg.error("没有获取到数据库中对应模型信息!")
                }
                else -> {
                    val jobID = modelEntity.jobID!!
                    val url = "http://$ip:$port/jobs/$jobID"
                    val result = HttpClient.get(url)
                        ?: throw RuntimeException("get logs from flink server exceptionally.")
                    val objectNode = objectMapper.readValue(result, ObjectNode::class.java)
                    logger.info("job json:$objectNode")


                    Msg.success()
                }
            }
        } catch (e: Exception) {
            logger.error("获取资源占用信息异常!$e")
            Msg.error("获取资源占用信息异常！")
        }
    }

    override fun getJobBusinessTrend(modelID: String, taskId: String, interval: Int, record: Int): Msg<Map<String, Map<String, List<Long>>>?> {
        return try {
            when (val modelEntity = ModelDao.get(modelID)) {
                null -> {
                    Msg.error("没有获取到数据库中对应模型信息!")
                }
                else -> {
                    val jobID = modelEntity.jobID!!
                    val url = "http://$ip:$port/jobs/$jobID"
                    val result = HttpClient.get(url)
                        ?: throw RuntimeException("get business trend from flink server exceptionally.")
                    val objectNode = objectMapper.readValue(result, ObjectNode::class.java)
                    logger.info("job json:$objectNode")
                    val vertices = objectNode["vertices"] as ArrayNode
                    val idMetricM = mutableMapOf<String, Map<String, List<Long>>>()
                    vertices.forEach {
                        val id = (it["id"] as TextNode).textValue()
                        val metrics = it["metrics"]
                        val startTime = it["start-time"].longValue()
                        val readRecords = metrics["read-records"].longValue()
                        val writeRecords = metrics["write-records"].longValue()
                        val delayRecords = readRecords - writeRecords
                        val capturetime = mutableListOf<Long>()
                        val targetCount = mutableListOf<Long>()
                        val handleCount = mutableListOf<Long>()
                        val realCount = mutableListOf<Long>()
                        val delayCount = mutableListOf<Long>()
                        val outputCount = mutableListOf<Long>()
                        capturetime.add(startTime)
                        targetCount.add(readRecords)
                        handleCount.add(writeRecords)
                        realCount.add(writeRecords)
                        delayCount.add(delayRecords)
                        outputCount.add(writeRecords)
                        val metricM = mutableMapOf<String, List<Long>>()
                        metricM["capturetime"] = capturetime
                        metricM["targetCount"] = targetCount
                        metricM["handleCount"] = handleCount
                        metricM["realCount"] = realCount
                        metricM["delayCount"] = delayCount
                        metricM["outputCount"] = outputCount
                        idMetricM[id] = metricM
                    }
                    Msg.success(idMetricM)
                }
            }
        } catch (e: Exception) {
            logger.error("获取业务指标信息异常!$e")
            Msg.error("获取业务指标信息异常！")
        }
    }
}
