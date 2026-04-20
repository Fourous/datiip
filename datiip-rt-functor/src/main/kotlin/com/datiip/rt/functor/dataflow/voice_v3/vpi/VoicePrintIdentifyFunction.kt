package com.datiip.rt.functor.dataflow.voice_v3.vpi

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.vo.voice.AudioFingerPrint
import com.datiip.rt.functor.dataflow.async.http.HttpAsyncFunction
import com.datiip.rt.functor.dataflow.voice.async.ReqData
import com.datiip.rt.functor.dataflow.voice.async.ReqFile
import com.datiip.rt.functor.dataflow.voice.async.RespError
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
 * 固定音频检索
 * created by Ruan Guo Chen on 2020/12/11
 */
class VoicePrintIdentifyFunction : HttpAsyncFunction<VoicePrintIdentifyRule>() {

    private val logger = LoggerFactory.getLogger(VoicePrintIdentifyFunction::class.java)

    override fun genRequestBody(value: Row, rule: VoicePrintIdentifyRule): String {
        logger.info("generate http request body for testing. $value")
        val voiceUrl = rule.voiceUrl
        val engineServiceIds = rule.engineServiceIds
        val afps = rule.afps
//        val target = afps.map {
//            ReqFile(it.afpId, voiceUrl.replace("{afpid}", it.afpId))
//        }
        //afps[0].afpId
        val keysA: String = afps[0].afpId
        val keysB: String = value.getField(rule.index2) as String
        val sourceIdA: String = ""
        val sourceIdB: String = ""
        val typeA: String = "voiceprint"
        val typeB: String = "voice"
//        @Suppress("UNCHECKED_CAST")
//        val left = value.getField(5) as Either.Left<Row, VoicePrintIdentifyRule>
//        val calculateRow = left.left()
//        val sourceVoiceID1 = calculateRow.getField(rule.index1) as String
//        val source1 = ReqFile(sourceVoiceID1, voiceUrl.replace("{afpid}", sourceVoiceID1))
//
//        val sourceVoiceID2 = calculateRow.getField(rule.index2) as String
//        val source2 = ReqFile(sourceVoiceID2, voiceUrl.replace("{afpid}", sourceVoiceID2))
//
//        val reqData = ReqData(UUID.randomUUID().toString(), rule.engine, listOf(source1, source2), target)
        val reqBody = ReqBody(engineServiceIds, keysA, keysB, sourceIdA, sourceIdB, typeA, typeB);
        logger.info("genRequestBody writeValueAsString=" + objectMapper.writeValueAsString(reqBody))
        return objectMapper.writeValueAsString(reqBody)
    }

    override fun callback(value: Row, resultFuture: ResultFuture<Row>, rule: VoicePrintIdentifyRule): Callback {
        val row = value
        return object : Callback {
            private val log = LoggerFactory.getLogger(VoicePrintIdentifyFunction::class.java)
            private val mapper: ObjectMapper = ObjectMapper().registerKotlinModule()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

            override fun onResponse(call: Call, response: Response) {
                val requestBody = response.request().body()
                if (response.isSuccessful) {
                    val respStr = response.body()?.string()
                        ?: error("Response body is null, request info: $requestBody")
                    val respBody = mapper.readValue<RespBody>(respStr, RespBody::class.java)
                    logger.info("onResponse response=" + respBody)
                    val targetMap = mutableMapOf<RespData, AudioFingerPrint>()
                    respBody.data?.forEach { resp ->
                        logger.info("onResponse response=" + respBody)
                        val task = rule.afps.firstOrNull { it.afpId == resp.target_file_id }
                        if (task != null && resp.score != null && resp.score.compareTo(task.threshold!!) > 0) {
                            targetMap[resp] = task
                        }
                    }
                    if (targetMap.isEmpty()) {
                        return
                    }
                    val opid = respBody.opid
                    val engine = respBody.engine
                    val version = respBody.version
                    @Suppress("UNCHECKED_CAST")
                    val left = row.getField(5) as Either.Left<Row, VoicePrintIdentifyRule>
                    val resultData = left.left()
                    val length = resultData.arity
                    val engineDataLength = 7
                    val rows = targetMap.map { (resp, afp) ->
                        val newRow = RowUtil.newSize(resultData, length + engineDataLength)
                        newRow.setField(length, opid)
                        newRow.setField(length + 1, opid)
                        newRow.setField(length + 2, engine)
                        newRow.setField(length + 3, version)
                        //newRow.setField(length + 4, rule.sourceId)
                        newRow.setField(length + 4, mapper.writeValueAsString(afp))
                        newRow.setField(length + 5, mapper.writeValueAsString(resp))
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

    override fun getMissionUrl(value: Row, rule: VoicePrintIdentifyRule): String {
        return rule.apiUrl
    }

    private data class ReqBody(
        val engineServiceIds: String, //比对引擎类型，不传选择默认引擎进行比对
        val keysA: String,  //对象A的key
        val keysB: String,  //对象B的key
        val sourceIdA: String, //对象A的数据源，当对象类型为语音时有效
        val sourceIdB: String, //对象B的数据源，当对象类型为语音时有效
        val typeA: String, //对象A的类型,voice-语音;voiceprint-声纹;number-号码
        val typeB: String //对象B的类型,voice-语音;voiceprint-声纹;number-号码
    )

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
        /* 待识别目标标识，非必填 */
        val source_file_id: String? = "",
        /* 比对目标标识，非必填 */
        val target_file_id: String? = "",
        val start: Int? = 0,
        val end: Int? = 0,
        /* 得分，0-100，非必填 */
        val score: Float? = 0.0F
    ) {
        override fun toString(): String {
            return "RespData(source_file_id='$source_file_id', target_file_id=$target_file_id, start='$start', end='$end', score='$score')"
        }
    }
}

