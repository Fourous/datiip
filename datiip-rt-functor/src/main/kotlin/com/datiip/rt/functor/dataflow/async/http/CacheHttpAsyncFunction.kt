package com.datiip.rt.functor.dataflow.async.http

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import okhttp3.Callback
import okhttp3.ConnectionPool
import okhttp3.MediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.async.ResultFuture
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction
import org.apache.flink.types.Either
import org.apache.flink.types.Row
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

/**
 * created by YuKang Hu on 2021/4/26
 */
@Suppress("UNCHECKED_CAST")
abstract class CacheHttpAsyncFunction<T> : RichAsyncFunction<List<Row>, Row> {

    private val logger: Logger = LoggerFactory.getLogger(CacheHttpAsyncFunction::class.java)

    //missionID和广播条件
    val missionMap: MutableMap<String, T> = HashMap()

    // Attributes
    lateinit var objectMapper: ObjectMapper

    private var connectTimeout: Long
    private var readTimeout: Long

    private var writeTimeout: Long
    private var maxConnTotal: Int
    private var mediaTypeString: String = "application/json;charset=UTF-8"

    @Transient
    private lateinit var okHttpClient: OkHttpClient
    @Transient
    private lateinit var mediaType: MediaType

    constructor() {
        // 连接超时
        this.connectTimeout = 30 * 1000
        // 读取超时
        this.readTimeout = 10 * 60 * 1000
        // 写入超时
        this.writeTimeout = 60 * 1000
        // 连接池
        this.maxConnTotal = 30
    }

    constructor(connectTimeout: Long, readTimeout: Long, writeTimeout: Long, maxConnTotal: Int) {
        this.connectTimeout = connectTimeout
        this.readTimeout = readTimeout
        this.writeTimeout = writeTimeout
        this.maxConnTotal = maxConnTotal
    }

    constructor(connectTimeout: Long, readTimeout: Long, writeTimeout: Long, maxConnTotal: Int, mediaType: String) {
        this.connectTimeout = connectTimeout
        this.readTimeout = readTimeout
        this.writeTimeout = writeTimeout
        this.maxConnTotal = maxConnTotal
        this.mediaTypeString = mediaType
    }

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

    override fun close() {
        okHttpClient.connectionPool().evictAll()
        okHttpClient.dispatcher().executorService().shutdown()
    }

    override fun asyncInvoke(values: List<Row>, resultFuture: ResultFuture<Row>) {
        logger.info("asyncInvoke rows:$values")
        val isDataValuesM = values.groupBy { it.getField(7) as Boolean }
        try {
            isDataValuesM.map { (isData, listRow) ->
                // 处理任务数据
                if (isData) {
                    logger.info("missionMap:$missionMap")
                    if (missionMap.isNotEmpty()) {
                        missionMap.forEach { (missionID, u) ->
                            listRow.map {
                                it.setField(2, missionID)
                            }
                            val reqBody = this.getRequestBody(listRow, u)
                            logger.info("requestBodyStr:$reqBody")
                            if (reqBody.isEmpty()) {
                                logger.error("async http request is empty, skip this record!")
                                return@forEach
                            }
                            val url = getMissionUrl(listRow, u)
                            val request = Request.Builder()
                                .url(url)
                                .post(RequestBody.create(mediaType, reqBody))
                                .build()
                            okHttpClient.newCall(request).enqueue(callback(listRow, resultFuture, u))
                        }
                    } else {
                        val voiceRule = listRow[0].getField(9) as T
                        val reqBody = this.getRequestBody(listRow, voiceRule)
                        logger.info("requestBodyStr:$reqBody")
                        if (reqBody.isEmpty()) {
                            logger.error("async http request is empty, skip this record!")
                            return
                        }
                        val url = getMissionUrl(listRow, voiceRule)
                        val request = Request.Builder()
                            .url(url)
                            .post(RequestBody.create(mediaType, reqBody))
                            .build()
                        logger.info("=========request:$request==========")
                        okHttpClient.newCall(request).enqueue(callback(listRow, resultFuture, voiceRule))
                    }
                } else {
                    // 处理广播mission信息
                    logger.info("receive mission broadcast.")
                    logger.info("group by rows:$listRow")
                    handleBroadcast(listRow)
                }
            }
        } catch (e: Exception) {
            logger.error("handle async data exceptionally.", e)
        }
    }

    private fun handleBroadcast(values: List<Row>) {
        values.forEach { value ->
            val missionID = value.getField(2) as String
            @Suppress("UNCHECKED_CAST")
            val right = value.getField(5) as Either.Right<Row, T>
            val option = value.getField(4) as String
            when (option) {
                "add" -> {
                    missionMap[missionID] = right.right()
                }
                "delete" -> {
                    missionMap.remove(missionID)
                }
            }
        }
    }

    /**
     * 根据子类需求生成http的请求参数
     *
     * @param values 数据
     * @param rule mission提交的任务条件
     */
    abstract fun getRequestBody(values: List<Row>, rule: T): String

    /**
     * 异步关联完成返回的数据处理
     *
     * @param values 数据
     * @param resultFuture 异步关联结果Future
     * @param rule mission提交的任务条件
     */
    abstract fun callback(values: List<Row>, resultFuture: ResultFuture<Row>, rule: T): Callback

    /**
     * 获取http请求的地址
     *
     * @param values 数据
     * @param rule mission提交的任务条件
     */
    abstract fun getMissionUrl(values: List<Row>, rule: T): String
}
