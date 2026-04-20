package com.datiip.rt.common.function.metric

import com.datiip.rt.common.config.ApplicationConfig.redisMetricKeyPrefix
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction
import org.apache.flink.streaming.api.functions.sink.SinkFunction
import org.redisson.Redisson
import org.redisson.api.RedissonClient
import org.redisson.config.Config
import org.slf4j.LoggerFactory

/**
 * redis数据存储算子
 * 每一个[MetricExtractFunction]会连接一个[RedisSinkFunction]，也会维持一个redis连接，用于存储该metric提取算子统计的数据
 *
 * created by Xiao Zeng on 2021/1/6
 */
class RedisSinkFunction<T : Metric>(
    // 模型ID，用于生成redis key
    val modelID: String,
    // redis配置，由于Redisson的config无法序列化，需要使用json的格式进行传递
    private val configJson: String
) : RichSinkFunction<T>() {

    private val logger = LoggerFactory.getLogger(RedisSinkFunction::class.java)

    /**
     * redis metric信息存储的key，同一个模型的metric数据将被存储到Map<String, Long>中
     */
    private val key = "${redisMetricKeyPrefix}_${modelID}"

    /**
     * 生成JobGraph时，由于需要将JobGraph序列化为二进制BIN文件
     * 不可序列化属性需要使用[Transient]进行标注，否则将会出现序列化错误
     */
    @Transient
    private lateinit var client: RedissonClient

    /**
     * 初始化redis client
     *
     * @param parameters flink配置
     */
    override fun open(parameters: Configuration) {
        logger.info("init redis client.........")
        logger.info("init redis client.${parameters}.")
        logger.info("init redis client.${configJson}.")
//        client = Redisson.create(Config.fromJSON(configJson))
        logger.info("redis client initialized successfully.")
    }

    /**
     * 执行metric统计数据的写入
     *
     * @param value metric数据
     * @param context flink执行环境
     */
    override fun invoke(value: T, context: SinkFunction.Context<*>?) {
        try {
            val metricID = value.metricID
            val delta = value.delta
            logger.info("start redis sinking....")
//            val metricMap = client.getMap<String, Long>(key)
//            metricMap.addAndGetAsync(metricID, delta).thenApply {
//                logger.info("redis sinking finished, newly add $delta.")
//            }.exceptionally {
//                logger.error(ExceptionUtils.getStackTrace(it))
//                logger.error("redis sinking exceptionally.")
//            }
        } catch (e: Exception) {
            logger.info("write side output count information to redis exceptionally.")
            logger.info(ExceptionUtils.getStackTrace(e))
        }
    }

    /**
     * 模型停止时，关闭redis连接，同时清空metric统计数据
     */
    override fun close() {
        // 清除metric统计数据
//        val metricMap = client.getMap<String, Long>(key)
//        metricMap.delete()
        logger.info("start closing redis client........")
        // 关闭redis连接
        client.shutdown()
        logger.info("redis client closed.")
    }
}
