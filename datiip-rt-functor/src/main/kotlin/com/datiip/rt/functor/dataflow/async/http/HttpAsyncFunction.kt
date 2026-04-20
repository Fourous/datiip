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
 * http异步方法父类
 *
 * created by Xiao Zeng on 2020/12/11
 */
abstract class HttpAsyncFunction<T> : RichAsyncFunction<Row, Row> {

    private val logger: Logger = LoggerFactory.getLogger(HttpAsyncFunction::class.java)

    // Attributes
    lateinit var objectMapper: ObjectMapper

    val missionMap: MutableMap<String, T> = HashMap()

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

    override fun asyncInvoke(value: Row, resultFuture: ResultFuture<Row>) {
        try {
            val isData = value.getField(7) as Boolean
            // 处理任务数据
            if (isData) {
                @Suppress("UNCHECKED_CAST") val rule = value.getField(9) as T
                val reqBody = this.genRequestBody(value, rule)
                if (reqBody.isEmpty()) {
                    logger.error("async http request is empty, skip this record!")
                }
                val url = getMissionUrl(value, rule)
                val request = Request.Builder()
                    .url(url)
                    .post(RequestBody.create(mediaType, reqBody))
                    .build()
                okHttpClient.newCall(request).enqueue(callback(value, resultFuture, rule))

            }
        } catch (e: Exception) {
            logger.error("handle async data exceptionally.", e)
        }
    }

    override fun close() {
        okHttpClient.connectionPool().evictAll()
        okHttpClient.dispatcher().executorService().shutdown()
    }

    /*open fun handleBroadcast(value: Row) {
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
    }*/

    /**
     * 根据子类需求生成http的请求参数
     *
     * @param value 数据
     * @param rule mission提交的任务条件
     */
    abstract fun genRequestBody(value: Row, rule: T): String

    /**
     * 异步关联完成返回的数据处理
     *
     * @param value 数据
     * @param resultFuture 异步关联结果Future
     * @param rule mission提交的任务条件
     */
    abstract fun callback(value: Row, resultFuture: ResultFuture<Row>, rule: T): Callback

    /**
     * 获取http请求的地址
     *
     * @param value 数据
     * @param rule mission提交的任务条件
     */
    abstract fun getMissionUrl(value: Row, rule: T): String
}
