package com.datiip.rt.functor.dataflow.async.http

import com.alibaba.fastjson.JSONArray
import com.alibaba.fastjson.JSONObject
import com.datiip.rt.functor.dataflow.pickingmetric.AllMetricVo
import com.datiip.rt.functor.dataflow.pickingmetric.LetParams
import com.datiip.rt.functor.dataflow.pickingmetric.OutMetric
import com.datiip.rt.functor.dataflow.pickingmetric.PickMetricResponse
import com.datiip.rt.functor.dataflow.pickingmetric.TableDictionaryResponse
import com.datiip.rt.functor.dataflow.pickingmetric.TimeStr2Format
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import okhttp3.Call
import okhttp3.Callback
import okhttp3.ConnectionPool
import okhttp3.MediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.async.ResultFuture
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction
import org.apache.flink.types.Row
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.io.IOException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

/**
 * @ClassName JsonCompletionHttpAsyncFunction
 * @Description
 * @Author huyukang
 * @Date 2021/10/18  10:08
 **/

class JsonCompletionHttpAsyncFunction : RichAsyncFunction<Row, AllMetricVo>() {


    private val logger: Logger = LoggerFactory.getLogger(JsonCompletionHttpAsyncFunction::class.java)

    // Attributes
    lateinit var objectMapper: ObjectMapper

    private val jobNameM: MutableMap<String, PickMetricResponse> = HashMap()
    private val tableM: MutableMap<String, TableDictionaryResponse> = HashMap()

    private var connectTimeout: Long = 30 * 1000
    private var readTimeout: Long = 10 * 60 * 1000

    private var writeTimeout: Long = 60 * 1000
    private var maxConnTotal: Int = 30
    private var mediaTypeString: String = "application/json;charset=UTF-8"

    @Transient
    private lateinit var okHttpClient: OkHttpClient
    @Transient
    private lateinit var mediaType: MediaType


    /**
     * 初始化资源
     * http传输的格式、http客户端、json序列化/反序列化
     *
     * @param parameters flink配置
     */
    override fun open(parameters: Configuration?) {
        this.objectMapper = ObjectMapper().registerKotlinModule()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        logger.info("HttpClientPool config: connectTimeout=$connectTimeout ms, readTimeout=$readTimeout ms, " +
            "writeTimeout=$writeTimeout ms, maxConnTotal=$maxConnTotal")
        mediaType = MediaType.get(mediaTypeString)
        okHttpClient = OkHttpClient.Builder()
            .retryOnConnectionFailure(true)
            .connectTimeout(connectTimeout, TimeUnit.MILLISECONDS)
            .readTimeout(readTimeout, TimeUnit.MILLISECONDS)
            .writeTimeout(writeTimeout, TimeUnit.MILLISECONDS)
            .connectionPool(ConnectionPool(maxConnTotal, 10, TimeUnit.MINUTES))
            .build()
        logger.info("http client initialized successfully.")
    }

    override fun asyncInvoke(value: Row, resultFuture: ResultFuture<AllMetricVo>) {
        try {
            val tableName = value.getField(0) as String
            val modelID = value.getField(1) as String
            val missionID = value.getField(2) as String
            val tableDataString = value.getField(3) as String
            val calculateRow = value.getField(5) as Row
            val recallDescribe = value.getField(6) as String
            val jobName = calculateRow.getField(0) as String
            logger.info("asyncInvoke=========$jobName")
            val dataFactoryInterfaceUrl = value.getField(7) as String
            val tableUrl = value.getField(9) as String
            val dataFactoryUrl = "$dataFactoryInterfaceUrl?id=$jobName"
            logger.info("dataFactoryUrl=========$dataFactoryUrl")
            var table = calculateRow.getField(8) as String
            val tableDictionaryUrl = "$tableUrl/$table"
            logger.info("tableDictionaryUrl=========$tableDictionaryUrl")
            val sourceName: String
            val dataSource: String
            var errorInfo = ""
            when {
                table.isBlank() -> {
                    sourceName = ""
                    dataSource = ""
                    errorInfo = "table isEmpty,unknown source_name and data_source"
                    table = ""
                }
                tableM.contains(table) -> {
                    val tableDictionaryResponse = tableM[table]
                    dataSource = tableDictionaryResponse?.dataSource ?: ""
                    sourceName = tableDictionaryResponse?.sourceName ?: ""
                    if(dataSource.isEmpty() || sourceName.isEmpty()){
                        errorInfo = "table $table unknown source_name and data_source"
                    }
                }
                else -> {
                    val tableRequest = Request.Builder()
                        .url(tableDictionaryUrl)
                        .get()
                        .build()
                    val execute = okHttpClient.newCall(tableRequest).execute()
                    logger.info("execute===================:$execute")
                    val tableMetaStr = execute.body()?.string() ?: error("table dictionary response body is null!")
                    val tableMetaM = JSONObject.parse(tableMetaStr) as JSONObject
                    val status = tableMetaM["status"] as Int
                    logger.info("status===================:$status")
                    if (status == 0) {
                        val tableResult = tableMetaM["result"] as JSONObject
                        sourceName = tableResult["sourceName"] as String
                        dataSource = tableResult["dataSource"] as String
                    } else {
                        sourceName = ""
                        dataSource = ""
                        errorInfo = "table $table unknown source_name and data_source"
                    }
                    tableM[table] = TableDictionaryResponse(dataSource, sourceName)
                }
            }
            val letName = calculateRow.getField(2) as String
            val rowBeginTime = calculateRow.getField(3) as String
            val ptd = calculateRow.getField(4) as String
            val ptdInterval = ptd.toLong() * 1000
            val metric = calculateRow.getField(5) as String
            val rowBusiBeginTime = calculateRow.getField(6) as String
            //val etd = calculateRow.getField(7) as String
            //val etdInterval = etd.toLong() * 1000
            val beginTime = TimeStr2Format.transTime(rowBeginTime)
            val metricValue = calculateRow.getField(9) as String

            //val endTime = TimeStr2Format.transTimePLUS(rowBeginTime, ptdInterval)
            val busiBeginTime = TimeStr2Format.transTime(rowBusiBeginTime)
            //val busiEndTime = TimeStr2Format.transTimePLUS(rowBusiBeginTime, etdInterval)
            var type = calculateRow.getField(10) as String
            val maxValue = calculateRow.getField(11) as String
            val minValue = calculateRow.getField(12) as String
            val countValue = calculateRow.getField(13) as String
            val meanValue = calculateRow.getField(14) as String
            val rateValue = calculateRow.getField(15) as String
            val batch = calculateRow.getField(16) as String
            val max = if (maxValue.isBlank()) {
                0L
            } else {
                maxValue.toLong()
            }
            val min = if (minValue.isBlank()) {
                0L
            } else {
                minValue.toLong()
            }
            val count = if (countValue.isBlank()) {
                0L
            } else {
                countValue.toLong()
            }
            val mean = if (meanValue.isBlank()) {
                0.toDouble()
            } else {
                meanValue.toDouble()
            }
            val rate = if (rateValue.isBlank()) {
                0.toDouble()
            } else {
                rateValue.toDouble()
            }
            val needValue = if (metricValue.isBlank()) {
                0L
            } else {
                metricValue.toLong()
            }
            if (type.isBlank()) {
                type = "counter"
            }
            val ptBeginTime = TimeStr2Format.transTime2Hour(beginTime)
            val etBeginTime = TimeStr2Format.transTime2Hour(busiBeginTime)
            val ptEndTime = TimeStr2Format.transTimePLUS(beginTime)
            logger.info("ptEndTime===================:$ptEndTime")
            val etEndTime = TimeStr2Format.transTimePLUS(busiBeginTime)
            logger.info("metric===================:$metric")
            val outMetric = OutMetric(metric, needValue, min, max, mean, rate, count, ptBeginTime, ptEndTime, dataSource, sourceName, table, jobName, letName, batch, etBeginTime, etEndTime, errorInfo)

            if (jobNameM.contains(jobName)) {
                val metricResponse = jobNameM[jobName]!!
                val areaCode = metricResponse.areaCode
                val nodeId = metricResponse.dataRunner
                val dbId = metricResponse.dbId
                val jobType = metricResponse.jobType
                val letParams = metricResponse.letParams
                val letType = when(letName){
                    "runlet" -> "runlet"
                    letParams.letName -> letParams.letType
                    else -> ""
                }
                logger.info("asyncInvoke letType:$letType")
                val network = metricResponse.network
                val spcode = metricResponse.spcode
                val allMetricVo = AllMetricVo(
                    tableName,
                    modelID,
                    missionID,
                    tableDataString,
                    recallDescribe,
                    jobName,
                    jobType,
                    letName,
                    letType,
                    metric,
                    needValue,
                    type,
                    table,
                    dataSource,
                    sourceName,
                    ptBeginTime,
                    ptEndTime,
                    etBeginTime,
                    etEndTime,
                    areaCode,
                    dbId,
                    batch,
                    network,
                    spcode,
                    max,
                    min,
                    count,
                    mean,
                    rate,
                    rowBeginTime,
                    ptdInterval,
                    nodeId,
                    errorInfo)
                logger.info("jobNameM contains jobName, ${allMetricVo.toString()}")
                resultFuture.complete(listOf(allMetricVo))
            } else {
                logger.info("asyncInvoke=========$dataFactoryUrl")
                val request = Request.Builder()
                    .url(dataFactoryUrl)
                    .get()
                    .build()
                okHttpClient.newCall(request).enqueue(callback(value, resultFuture, jobName, type, outMetric))
            }

        } catch (e: Exception) {
            logger.error("handle async data exceptionally.", e)
        }
    }

    override fun close() {
        okHttpClient.connectionPool().evictAll()
        okHttpClient.dispatcher().executorService().shutdown()
    }

    /**
     * 异步关联完成返回的数据处理
     *
     * @param value 数据
     * @param resultFuture 异步关联结果Future
     */
    fun callback(value: Row, resultFuture: ResultFuture<AllMetricVo>, jobName: String, type: String, outMetric: OutMetric): Callback {
        logger.info("callback===============into")
        val row = value
        return object : Callback {
            /*private val mapper: ObjectMapper = ObjectMapper().registerKotlinModule()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)*/
            override fun onFailure(call: Call, e: IOException) {
                logger.info("timeout row:$row")
                var retry = row.getField(8) as Int
                logger.info("retry:$retry")
                row.setField(8, --retry)
                if (retry >= 0) {
                    logger.warn("http async request failure, retry count is $retry")
                    asyncInvoke(row, resultFuture)
                } else {
                    logger.error("http async request failure until max retry, start cancelling.")
                    call.cancel()
                }
            }

            override fun onResponse(call: Call, response: Response) {
                if (response.isSuccessful) {
                    logger.info("response successfully!!!!!!!!!!!!")
                    val respStr = response.body()?.string()
                        ?: error("Response body is null!")
                    logger.info("respStr===============$respStr")
                    val responseBody = JSONObject.parse(respStr) as JSONObject
                    logger.info("responseBody===============$responseBody")
                    logger.info("JSONObject result===============${responseBody["result"]}")
                    //val containsKey = responseBody.containsKey("result")
                    val result = responseBody["result"] as JSONObject?

                    //val nodeId = result["dataRunner"] as String
                    val etlJobDataStr = result?.get("etlJobData") as String?
                    val etlJsonObject = JSONObject.parse(etlJobDataStr) as JSONObject?
                    val datarunner = etlJsonObject?.get("datarunner") as String? ?: ""
                    val nodeId = "datiip.etl.$datarunner"
                    val metrics = etlJsonObject?.get("metrics") as JSONObject?
                    val metricsProperties = metrics?.get("properties") as JSONObject?
                    val jobType = metricsProperties?.get("jobType") as String? ?: "0"
                    val tableName = row.getField(0) as String
                    val modelID = row.getField(1) as String
                    val missionID = row.getField(2) as String
                    val tableDataString = row.getField(3) as String
                    val calculateRow = row.getField(5) as Row
                    val recallDescribe = row.getField(6) as String
                    var areaCode = ""
                    var letType = ""
                    var dbId = ""
                    val spcode = ""
                    val network = ""
                    val datalake: JSONObject
                    val properties: JSONObject
                    val letName = outMetric.letName
                    when {
                        letName.contains("input") -> {
                            val inlets = etlJsonObject?.get("inlets") as JSONArray?
                            val inlet = inlets?.get(0) as JSONObject?
                            letType = inlet?.get("type") as String
                            datalake = inlet["datalake"] as JSONObject
                            dbId = datalake["name"] as String
                            properties = datalake["properties"] as JSONObject
                            areaCode = properties["areaCode"] as String? ?: ""
                        }
                        letName.contains("output") -> {
                            val outlets = etlJsonObject?.get("outlets") as JSONArray
                            val outlet = outlets[0] as JSONObject
                            letType = outlet["type"] as String
                            datalake = outlet["datalake"] as JSONObject
                            dbId = datalake["name"] as String
                            properties = datalake["properties"] as JSONObject
                            areaCode = properties["areaCode"] as String? ?: ""
                        }
                        letName == "runlet" -> {
                            letType = "runlet"
                            dbId = ""
                            areaCode = ""
                        }
                    }

                    val letParams = LetParams(letName, letType)
                    jobNameM[jobName] = PickMetricResponse(nodeId, areaCode, jobType, dbId, letParams, spcode, network)
                    val ptd = calculateRow.getField(4) as String
                    val ptdInterval = ptd.toLong() * 1000
                    val rowBeginTime = calculateRow.getField(3) as String
                    val metric = outMetric.metricName
                    val needValue = outMetric.metricValue
                    val batch = outMetric.batch
                    val count = outMetric.count
                    val dataSource = outMetric.dataSource
                    val sourceName = outMetric.sourceName
                    val table = outMetric.tableName
                    val etBeginTime = outMetric.etBeginTime
                    val etEndTime = outMetric.etEndTime
                    val max = outMetric.max
                    val mean = outMetric.mean
                    val min = outMetric.min
                    val ptBeginTime = outMetric.ptBeginTime
                    val ptEndTime = outMetric.ptEndTime
                    val rate = outMetric.rate
                    val errorInfo = outMetric.errorInfo
                    val allMetricVo = AllMetricVo(
                        tableName,
                        modelID,
                        missionID,
                        tableDataString,
                        recallDescribe,
                        jobName,
                        jobType,
                        letName,
                        letType,
                        metric,
                        needValue,
                        type,
                        table,
                        dataSource,
                        sourceName,
                        ptBeginTime,
                        ptEndTime,
                        etBeginTime,
                        etEndTime,
                        areaCode,
                        dbId,
                        batch,
                        network,
                        spcode,
                        max,
                        min,
                        count,
                        mean,
                        rate,
                        rowBeginTime,
                        ptdInterval,
                        nodeId,
                        errorInfo)
                    logger.info("async request dataFactory interface successfully, ${allMetricVo.toString()}")
                    resultFuture.complete(listOf(allMetricVo))
                } else {
                    logger.error("async request dataFactory interface failed.")
                    resultFuture.completeExceptionally(RuntimeException("async request dataFactory interface failed."))
                }
            }

        }
    }

    override fun timeout(input: Row, resultFuture: ResultFuture<AllMetricVo>) {
        logger.info("timeout row:$input")
        var retry = input.getField(8) as Int
        logger.info("retry:$retry")
        input.setField(8, --retry)
        if (retry >= 0) {
            logger.warn("http async request timeout, retry count is $retry")
            asyncInvoke(input, resultFuture)
        } else {
            logger.error("http async request failure until max retry, complete exceptionally.")
            resultFuture.completeExceptionally(TimeoutException("http async request failure until max retry, complete exceptionally."))
        }
    }

}
