package com.datiip.rt.functor.dataflow.voice2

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
import org.apache.flink.types.Row
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

/**
 * @ClassName HttpAsyncFunctionNew
 * @Description
 * @Author huyukang
 * @Date 2021/8/30  16:37
 **/

@Suppress("UNCHECKED_CAST")
abstract class HttpAsyncFunctionNew<T> : RichAsyncFunction<Row, Row> {

    private val logger: Logger = LoggerFactory.getLogger(HttpAsyncFunctionNew::class.java)

    // Attributes
    lateinit var objectMapper: ObjectMapper

    private var connectTimeout: Long
    private var readTimeout: Long

    private var writeTimeout: Long
    private var maxConnTotal: Int
    private var mediaTypeString: String = "application/json;charset=UTF-8"

    @Transient
    private lateinit var
        okHttpClient: OkHttpClient
    @Transient
    private lateinit var mediaType: MediaType

    constructor() {
        // 连接超时时间
        this.connectTimeout = 30 * 1000
        // 读取超时时间
        this.readTimeout = 10 * 60 * 1000
        // 写入超时时间
        this.writeTimeout = 60 * 1000
        // 连接池最大连接数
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
    //异步处理函数的主执行方法
    override fun asyncInvoke(value: Row, resultFuture: ResultFuture<Row>) {
        try {
            val voiceRule = value.getField(7) as T
            val reqBody = this.genRequestBody(value, voiceRule)
            if (reqBody.isEmpty()) {
                logger.error("async http request is empty, skip this record!")
                return
            }
            val url = getMissionUrl(value, voiceRule)
            val request = Request.Builder()
                .url(url)
                .post(RequestBody.create(mediaType, reqBody))
                .build()
            okHttpClient.newCall(request).enqueue(callback(value, resultFuture, voiceRule))
        } catch (e: Exception) {
            logger.error("handle async data exceptionally.", e)
        }
    }

    override fun close() {
        okHttpClient.connectionPool().evictAll()
        okHttpClient.dispatcher().executorService().shutdown()
    }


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
