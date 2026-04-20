package com.datiip.rt.functor.dataflow.async

import com.datiip.rt.functor.dataflow.async.http.JsonCompletionHttpAsyncFunction
import com.datiip.rt.functor.dataflow.async.jdbc.JdbcAsyncFunction
import com.datiip.rt.functor.dataflow.async.jdbc.JdbcCacheAsyncFunction
import com.datiip.rt.functor.dataflow.async.jdbc.RedisAsyncFunction
import com.datiip.rt.functor.dataflow.async.jdbc.RedisKeyValueAsyncFunction
import com.datiip.rt.functor.dataflow.pickingmetric.AllMetricVo
import com.datiip.rt.functor.dataflow.voice.async.AudioFingerPrintIdentifyFunction
import com.datiip.rt.functor.dataflow.voice.async.InLidKwsIdentifyFunction
import com.datiip.rt.functor.dataflow.voice.async.VoicePrintIdentifyFunction
import com.datiip.rt.functor.dataflow.voiceAudioFinger.AudioFingerWindowFunction
import com.datiip.rt.functor.dataflow.voiceComparison.VoiceComparisonIdentifyFunction
import com.datiip.rt.functor.dataflow.voiceComparison.VoiceComparisonWindowFunction
import com.datiip.rt.functor.dataflow.voiceInLidKws.InLidKwsWindowFunction
import com.datiip.rt.metadata.model.Datalake
import org.apache.flink.streaming.api.functions.async.AsyncFunction
import org.apache.flink.types.Row
import java.util.*

/**
 * 异步服务工厂
 *
 * created by Xiao Zeng on 2020/12/11
 */
object AsyncFunctionFactory {

    /**
     * http相关的异步服务
     *
     * @param functorName 算子名称
     */
    fun getHttpAsync(functorName: String): AsyncFunction<Row, Row> {
        return when (functorName) {
            "audioFingerPrintIdentify" -> AudioFingerPrintIdentifyFunction()
            "inLidKwsIdentify" -> InLidKwsIdentifyFunction()
            "voicePrintIdentify" -> VoicePrintIdentifyFunction()
            "voiceComparisonIdentify" -> VoiceComparisonIdentifyFunction()
            else -> throw IllegalArgumentException("unknown functor $functorName, please check model parameter.")
        }
    }

    /**
     * 用自定义触发器，同时按 数据量和时间 触发计算
     */
    fun getHttpCacheAsync(functorName: String): AsyncFunction<List<Row>, Row> {
        return when (functorName) {
            "voiceComparisonWindowFunctor" -> VoiceComparisonWindowFunction()
            "inLidKwsWindowFunctor" -> InLidKwsWindowFunction()
            "audioFingerWindowFunctor" -> AudioFingerWindowFunction()
            else -> throw IllegalArgumentException("unknown functor $functorName, please check model parameter.")
        }
    }

    /**
     * jdbc相关的异步服务
     *
     * @param functorName 算子名称
     * @param datalake 数据库配置
     * @param externalColumns 数据库中关联字段列表
     * @param sql 执行的sql
     * @param rowColumnsIndex 流数据中关联的字段列表
     */
    fun getJdbcAsync(functorName: String, datalake: Datalake, externalColumns: List<String>, sql: String, rowColumnsIndex: List<Int>): AsyncFunction<Row, Row> {
        return when (functorName) {
            "jdbcAsync" -> JdbcAsyncFunction(datalake, externalColumns, sql, rowColumnsIndex)
            else -> throw IllegalArgumentException("unknown functor $functorName, please check model parameter.")
        }
    }

    /**
     * jdbc相关的异步服务
     *
     * @param functorName 算子名称
     * @param datalake 数据库配置
     * @param externalColumns 数据库中关联字段列表
     * @param sql 执行的sql
     * @param rowColumnsIndex 流数据中关联的字段列表
     */
    fun getJdbcCacheAsync(functorName: String, datalake: Datalake, externalColumns: List<String>, externalColumnsName: List<String>,
                          sql: String, preSql: String, rowColumnsIndex: List<Int>, resourceID: String,
                          cacheExpire: Long, capacity: Int, redisConfig: String): AsyncFunction<Row, Row> {
        return when (functorName) {
            "jdbcCacheAsync" -> JdbcCacheAsyncFunction(datalake, externalColumns,
                externalColumnsName, sql, preSql, rowColumnsIndex, resourceID, cacheExpire, capacity, redisConfig)
            else -> throw IllegalArgumentException("unknown functor $functorName, please check model parameter.")
        }
    }

    /**
     * jdbc相关的异步服务
     *
     * @param functorName 算子名称
     * @param datalake 数据库配置
     * @param externalColumns 数据库中关联字段列表
     * @param sql 执行的sql
     * @param rowColumnsIndex 流数据中关联的字段列表
     */
    fun getRedisKeyValueAsync(functorName: String, correlationColumns: List<String>,
                              properties: Properties, indices1: List<Int>, keyPrefix: String, keySeperator: String): AsyncFunction<Row, Row> {
        return when (functorName) {
            "redisValueKeyAsync" -> RedisKeyValueAsyncFunction(correlationColumns, properties, indices1, keyPrefix, keySeperator)
            else -> throw IllegalArgumentException("unknown functor $functorName, please check model parameter.")
        }
    }

    /**
     * redis相关的异步服务
     *
     * @param functorName 算子名称
     * @param indices1 流数据中的关联字段下标集合
     * @param resourceID 资源id
     * @param indices2 redis中的关联字段下标集合
     * @param redisConfig redis配置
     */
    fun getRedisAsync(functorName: String, indices1: List<Int>, resourceID: String, indices2: List<Int>, redisConfig: String): AsyncFunction<Row, Row> {
        return when (functorName) {
            "redisAsync" -> RedisAsyncFunction(indices1, resourceID, indices2, redisConfig)
            else -> throw IllegalArgumentException("unknown functor $functorName, please check model parameter.")
        }
    }

    /**
     * 原始指标json补全
     *
     */
    fun getJsonCompletionHttpAsync(functorName: String): AsyncFunction<Row, AllMetricVo> {
        return when (functorName) {
            "pickMetricJsonCompletion" -> JsonCompletionHttpAsyncFunction()
            else -> throw IllegalArgumentException("unknown functor $functorName, please check model parameter.")
        }
    }


}
