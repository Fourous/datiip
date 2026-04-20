package com.datiip.rt.functor.dataflow.voiceComparison

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.vo.voice.VoiceComparisonPrint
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
import java.util.concurrent.TimeoutException

/**
 * created by YuKang Hu on 2021/4/24
 */
class VoiceComparisonIdentifyFunction : HttpAsyncFunction<VoiceComparisonIdentify.VoiceComparisonVoiceRule>() {
    private val logger = LoggerFactory.getLogger(VoiceComparisonIdentifyFunction::class.java)
    override fun genRequestBody(value: Row, rule: VoiceComparisonIdentify.VoiceComparisonVoiceRule): String {
        logger.info("generate http request body for testing. $value")
        val vps = rule.vps

        @Suppress("UNCHECKED_CAST")
        val left = value.getField(5) as Either.Left<Row, VoiceComparisonIdentify.VoiceComparisonVoiceRule>
        val calculateRow = left.left()
        val keyA = calculateRow.getField(rule.indexA) as String
        val keyB = calculateRow.getField(rule.indexB) as String
        val voiceKey = "$keyA,$keyB"
        val vpIds = vps.joinToString(",") { it.vpId }
        val reqData = RequestBody("","923_TB_CDR","",voiceKey,vpIds)
        return objectMapper.writeValueAsString(reqData)
    }

    override fun callback(value: Row, resultFuture: ResultFuture<Row>, rule: VoiceComparisonIdentify.VoiceComparisonVoiceRule): Callback {
        val row = value
        return object : Callback {

            private val log = LoggerFactory.getLogger(VoiceComparisonIdentifyFunction::class.java)
            private val mapper: ObjectMapper = ObjectMapper().registerKotlinModule()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

            override fun onResponse(call: Call, response: Response) {
                val requestBody = response.request().body()
                if (response.isSuccessful) {
                    val respStr = response.body()?.string()
                        ?: error("Response body is null, request info: $requestBody")
                    val respBody = mapper.readValue(respStr, ResponseBody::class.java)
                    val targetMap = mutableMapOf<ResponseData, VoiceComparisonPrint>()
                    respBody.data?.forEach { resp ->
                        val task = rule.vps.firstOrNull { it.vpId == resp.keyB }
                        if (task != null && resp.score != null && resp.score.compareTo(task.score!!) > 0) {
                            targetMap[resp] = task
                        }
                    }
                    if (targetMap.isEmpty()) {
                        return
                    }
                    //val opid = respBody.opid
                    @Suppress("UNCHECKED_CAST")
                    val left = row.getField(5) as Either.Left<Row, VoiceComparisonIdentify.VoiceComparisonVoiceRule>
                    val resultData = left.left()
                    //val length = resultData.arity
                    //val engineDataLength = 4
                    val keyA = resultData.getField(rule.indexA) as String
                    val keyB = resultData.getField(rule.indexB) as String
                    val voiceKeys = targetMap.keys.map {
                        it.keyA
                    }
                    if(voiceKeys.contains(keyA) || voiceKeys.contains(keyB)){
                        row.setField(5, resultData)
                        val newRow = Row.project(row, (0 until 6).toList().toIntArray())
                        resultFuture.complete(listOf(newRow))
                        logger.info("async request voice engine successfully, $newRow")
                    }
                } else {
                    logger.error("async request voice engine failed.")
                    resultFuture.completeExceptionally(RuntimeException("async request voice engine failed."))
                }
            }

            override fun onFailure(call: Call, e: IOException) {
                var retry = value.getField(7) as Int
                value.setField(7, --retry)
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
        var retry = input.getField(7) as Int
        input.setField(7, --retry)
        if (retry >= 0) {
            logger.warn("http async request timeout, retry count is $retry")
            asyncInvoke(input, resultFuture)
        } else {
            logger.error("http async request failure until max retry, complete exceptionally.")
            resultFuture.completeExceptionally(TimeoutException("http async request failure until max retry, complete exceptionally."))
        }
    }

    override fun getMissionUrl(value: Row, rule: VoiceComparisonIdentify.VoiceComparisonVoiceRule): String {
        return rule.engineUrl
    }

    private data class ResponseBody(
        val opid: String,
        val status: Boolean,
        val count: Int,
        val msg: String,
        val detail: String? = null,
        /* 结果数据，异常情况下服务端可能返回null */
        val data: List<ResponseData>? = null
    ){
        override fun toString(): String {
            return "ResponseBody(opid='$opid', status=$status, count=$count, msg='$msg', detail='$detail', data=$data)"
        }
    }

    private data class ResponseData(
        val engineServiceId: String? = "",
        val keyA: String? = "",
        val keyB: String? = "",
        val keyTypeA: String? = "",
        val keyTypeB: String? = "",
        val relateNumA: String? = "",
        val relateNumB: String? = "",
        val score: Float? = 0F
    ){
        override fun toString(): String {
            return "ResponseData(engineServiceId='$engineServiceId', keyA='$keyA', keyB='$keyB', keyTypeA='$keyTypeA', keyTypeB='$keyTypeB', relateNumA='$relateNumA', relateNumB='$relateNumB', score=$score)"
        }
    }
}
