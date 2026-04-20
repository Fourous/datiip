package com.datiip.rt.functor.dataflow.voice.async

import com.alibaba.fastjson.JSONObject
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.vo.voice.InLidKws
import com.datiip.rt.functor.dataflow.async.http.HttpAsyncFunction
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import okhttp3.Call
import okhttp3.Callback
import okhttp3.Response
import org.apache.flink.streaming.api.functions.async.ResultFuture
import org.apache.flink.types.Either
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import java.io.IOException
import java.util.UUID
import java.util.concurrent.TimeoutException

/**
 *
 * @author 语种无关关键词检索
 * created by Xiao Zeng on 2020/12/11
 */
class InLidKwsIdentifyFunction : HttpAsyncFunction<InLidKwsIdentify.InLidKwsVoiceRule>() {

    private val logger = LoggerFactory.getLogger(InLidKwsIdentifyFunction::class.java)

    override fun genRequestBody(value: Row, rule: InLidKwsIdentify.InLidKwsVoiceRule): String {
        logger.info("generate http request body for testing. $value")
        val voiceUrl = rule.voiceUrl
        val modelUrl = rule.modelUrl
        val inLid = rule.inLidKws
        val target = inLid.map {
            ReqFile(it.ilid, modelUrl + it.ilid)
        }
        @Suppress("UNCHECKED_CAST")
        val left = value.getField(5) as Either.Left<Row, InLidKwsIdentify.InLidKwsVoiceRule>
        val calculateRow = left.left()
        val sourceVoiceID = calculateRow.getField(rule.index) as String
        val source = ReqFile(sourceVoiceID, voiceUrl + sourceVoiceID)
        val reqData = ReqData(UUID.randomUUID().toString(), rule.engine, listOf(source), target)
        return objectMapper.writeValueAsString(reqData)
    }

    override fun callback(value: Row, resultFuture: ResultFuture<Row>, rule: InLidKwsIdentify.InLidKwsVoiceRule): Callback {
        val row = value
        return object : Callback {

            private val log = LoggerFactory.getLogger(InLidKwsIdentifyFunction::class.java)
            private val mapper: ObjectMapper = ObjectMapper().registerKotlinModule()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

            override fun onResponse(call: Call, response: Response) {
                val requestBody = response.request().body()
                if (response.isSuccessful) {
                    val respStr = response.body()?.string()
                        ?: error("Response body is null, request info: $requestBody")
                    logger.info("========responseStr========={}",respStr)
                    val respBody = JSONObject.parseObject(respStr,RespBody::class.java)
//                    val respBody = mapper.readValue<RespBody>(respStr, RespBody::class.java)
                    val targetMap = mutableMapOf<List<RespHitKws>, InLidKws>()
                    respBody.data?.forEach { resp: RespData ->
                        rule.inLidKws.forEach {
                            val target = resp.hitkws?.filter { hitKws ->
                                it.ilid == hitKws.model_id && hitKws.score != null && hitKws.score.compareTo(it.threshold!!) > 0
                            }
                            if (!target.isNullOrEmpty()) {
                                targetMap[target] = it
                            }
                        }
                    }
                    if (targetMap.isEmpty()) {
                        return
                    }
                    val opid = respBody.opid
                    val engine = respBody.engine
                    val version = respBody.version
                    @Suppress("UNCHECKED_CAST")
                    val left = row.getField(5) as Either.Left<Row, InLidKwsIdentify.InLidKwsVoiceRule>
                    val resultData = left.left()
                    val length = resultData.arity
                    val engineDataLength = 7
                    val rows = targetMap.map { (respHitKws, lid) ->
                        val newRow = RowUtil.newSize(resultData, length + engineDataLength)
                        newRow.setField(length, opid)
                        newRow.setField(length + 1, opid)
                        newRow.setField(length + 2, engine)
                        newRow.setField(length + 3, version)
                        newRow.setField(length + 4, rule.sourceId)
                        newRow.setField(length + 5, mapper.writeValueAsString(lid))
                        newRow.setField(length + 6, mapper.writeValueAsString(respHitKws))
                        row.setField(5, newRow)
                        Row.project(row, (0 until 7).toList().toIntArray())
                    }
                    resultFuture.complete(rows)
                    logger.info("async request voice engine successfully, $rows")
                } else {
                    logger.error("async request voice engine failed.")
                    resultFuture.completeExceptionally(RuntimeException("async request voice engine failed."))
                }
            }

            override fun onFailure(call: Call, e: IOException) {
                var retry = value.getField(8) as Int
                value.setField(8, --retry)
                if (retry >= 0) {
                    log.warn("http async request failure, retry count is $retry", e)
                    asyncInvoke(value, resultFuture)
                } else {
                    log.error("http async request failure until max retry, start cancelling.", e)
                    call.cancel()
                }
            }
        }
    }

    override fun timeout(input: Row, resultFuture: ResultFuture<Row>) {
        var retry = input.getField(8) as Int
        input.setField(8, --retry)
        if (retry >= 0) {
            logger.warn("http async request timeout, retry count is $retry")
            asyncInvoke(input, resultFuture)
        } else {
            logger.error("http async request failure until max retry, complete exceptionally.")
            resultFuture.completeExceptionally(TimeoutException("http async request failure until max retry, complete exceptionally."))
        }
    }

    override fun getMissionUrl(value: Row, rule: InLidKwsIdentify.InLidKwsVoiceRule): String {
        return rule.engineUrl
    }

    /** 响应体 */
    private data class RespBody(
        /* 操作id，必填 */
        val opid: String,
        /* 引擎厂家，必填 */
        val engine: String,
        /* 引擎版本，必填 */
        val version: String,
        /* 标识位，必填 */
        val flag: Boolean,
        /* 错误信息，非必填 */
        val error: List<RespError>?,
        /* 结果，异常情况下服务端可能不返回，因此非必填 */
        val data: List<RespData>?
    ) {
        override fun toString(): String {
            return "RespBody(opid='$opid', engine='$engine', version='$version', flag=$flag, error=$error, data=$data)"
        }
    }

    private data class RespData(
        /* 文件标识，必填 */
        val id: String? = "",
        /* 中标模型列表，必填 */
        val hitkws: List<RespHitKws>?
    ) {
        override fun toString(): String {
            return "RespData(id='$id', hitkws=$hitkws)"
        }
    }

    private data class RespHitKws(
        /* 中标模型id，必填 */
        val model_id: String? = "",
        /* 语音段开始时间，必填 */
        val start: Int = 0,
        /* 语音段结束时间，必填 */
        val end: Int = 0,
        /* 置信度，必填 */
        val score: Float? = 0.0F
    ) {
        override fun toString(): String {
            return "RespHitKws(model_id=$model_id, start='$start', end='$end', score='$score')"
        }
    }

}
