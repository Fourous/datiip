package com.datiip.rt.functor.dataflow.voiceComparison

import com.datiip.rt.common.vo.voice.VoiceComparisonPrint
import com.datiip.rt.functor.dataflow.async.http.CacheHttpAsyncFunction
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

/**
 * created by YuKang Hu on 2021/4/25
 */
class VoiceComparisonWindowFunction : CacheHttpAsyncFunction<VoiceComparisonIdentify.VoiceComparisonVoiceRule>() {
    private val logger = LoggerFactory.getLogger(VoiceComparisonWindowFunction::class.java)

    override fun getMissionUrl(values: List<Row>, rule: VoiceComparisonIdentify.VoiceComparisonVoiceRule): String {
        logger.info("rule.engineUrl:${rule.engineUrl}")
        return rule.engineUrl
    }

    override fun timeout(inputs: List<Row>, resultFuture: ResultFuture<Row>) {
        logger.info("timeout rows:$inputs")
        val input = inputs[0]
        logger.info("timeout row[0]:$input")
        var retry = input.getField(8) as Int
        logger.info("retry:$retry")
        if (retry >= 0) {
            logger.warn("http async request timeout, retry count is $retry")
            retry--
            val newRows = inputs.map {
                it.setField(8, retry)
                it
            }
            logger.info("timeout newRows:$newRows")
            asyncInvoke(newRows, resultFuture)
        } else {
            logger.error("http async request failure until max retry, complete exceptionally.")
            //resultFuture.completeExceptionally(TimeoutException("http async request failure until max retry, complete exceptionally."))
        }
    }

    data class ResponseBody(
        val opid: String,
        val status: Boolean,
        val count: Int,
        val msg: String?,
        val detail: String? = null,
        /* 结果数据，异常情况下服务端可能返回null */
        val data: List<ResponseData>? = null
    ) {
        override fun toString(): String {
            return "ResponseBody(opid='$opid', status=$status, count=$count, msg='$msg', detail='$detail', data=$data)"
        }
    }

    data class ResponseData(
        val keyA: String? = "",
        val keyB: String? = "",
        val relateNumA: String? = "",
        val relateNumB: String? = "",
        val keyTypeA: String? = "",
        val keyTypeB: String? = "",
        val score: Float? = 0F,
        val engineServiceId: String? = ""
    ) {
        override fun toString(): String {
            return "ResponseData(keyA='$keyA', keyB='$keyB', keyTypeA='$keyTypeA', relateNumA='$relateNumA', relateNumB='$relateNumB', keyTypeB='$keyTypeB', score=$score, engineServiceId='$engineServiceId' )"
        }
    }

    /*private data class ResponseBody2(
        val opid: String,
        val status: Boolean,
        val count: Int,
        val msg: String,
        val detail: String? = null,
        *//* 结果数据，异常情况下服务端可能返回null *//*
        val data: List<ResponseData2>? = null
    ) {
        override fun toString(): String {
            return "ResponseBody(opid='$opid', status=$status, count=$count, msg='$msg', detail='$detail', data=$data)"
        }
    }

    private data class ResponseData2(
        val taskId: String? = "",
        val engineId: String? = "",
        val keyA: String? = "",
        val keyB: String? = "",
        val typeA: String? = "",
        val typeB: String? = "",
        val compareTime: String? = "",
        val score: Float? = 0F
    ) {
        override fun toString(): String {
            return "ResponseData(taskId='$taskId', engineId='$engineId', keyA='$keyA', keyB='$keyB', typeA='$typeA', typeB='$typeB', compareTime='$compareTime', score=$score)"
        }
    }*/
    data class Result(
        val memo: String,
        val result: ResponseBody,
        val status: Int
    ) {
        override fun toString(): String {
            return "Result(memo='$memo', result=$result, status=$status)"
        }
    }

    override fun getRequestBody(values: List<Row>, rule: VoiceComparisonIdentify.VoiceComparisonVoiceRule): String {

        logger.info("generate http request body for testing. $values")
        val vps = rule.vps
        logger.info("rule.vps:${rule.vps}")
        val voiceKeySet = mutableSetOf<String>()
        val voiceKeys = values.forEach { value ->
            @Suppress("UNCHECKED_CAST")
            val left = value.getField(5) as Either.Left<Row, VoiceComparisonIdentify.VoiceComparisonVoiceRule>
            val calculateRow = left.left()
            val keyA = calculateRow.getField(rule.indexA) as String
            val keyB = calculateRow.getField(rule.indexB) as String
            if (!voiceKeySet.contains(keyA)) {
                voiceKeySet.add(keyA)
            }
            if (!voiceKeySet.contains(keyB)) {
                voiceKeySet.add(keyB)
            }
        }
        logger.info("voiceKeys:$voiceKeys")
        val voiceKey = voiceKeySet.joinToString(",")
        val vpIdSet = mutableSetOf<String>()
        vps.forEach {
            if (!vpIdSet.contains(it.vpId)) {
                vpIdSet.add(it.vpId)
            }
        }
        val vpIds = vpIdSet.joinToString(",")
        logger.info("all voiceKey:$voiceKey")
        logger.info("vpIds:$vpIds")
        val reqData = RequestBody("", "dwd_dxsj_yyzxjgb_test", "", voiceKey, vpIds)
        logger.info("reqData:$reqData")
        return objectMapper.writeValueAsString(reqData)
    }

    override fun callback(values: List<Row>, resultFuture: ResultFuture<Row>, rule: VoiceComparisonIdentify.VoiceComparisonVoiceRule): Callback {
        logger.info("callback values:$values")
        val rows = values
        return object : Callback {

            private val log = LoggerFactory.getLogger(VoiceComparisonWindowFunction::class.java)
            private val mapper: ObjectMapper = ObjectMapper().registerKotlinModule()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

            override fun onResponse(call: Call, response: Response) {
                val requestBody = response.request().body()
                if (response.isSuccessful) {
                    val respStr = response.body()?.string()?.replace("$", "\$")
                        ?: error("Response body is null, request info: $requestBody")
                    log.info("respStr:$respStr")
                    /*val result = mapper.readValue(respStr, Result::class.java)
                    val respBody = result.result*/
                    val respBody = mapper.readValue(respStr, ResponseBody::class.java)
                    log.info("respBody:$respBody")
                    val targetMap = mutableMapOf<ResponseData, VoiceComparisonPrint>()
                    respBody.data?.forEach { resp ->
                        val task = rule.vps.firstOrNull { it.vpId == resp.keyB }
                        if (task != null && resp.score != null && resp.score.compareTo(task.score!!) > 0) {
                            targetMap[resp] = task
                        }
                    }
                    log.info("targetMap:$targetMap")
                    if (targetMap.isEmpty()) {
                        return
                    }
                    //val opid = respBody.opid
                    val voiceKeys = targetMap.keys.map {
                        it.keyA
                    }
                    val resultRows = rows.map { row ->
                        @Suppress("UNCHECKED_CAST")
                        val left = row.getField(5) as Either.Left<Row, VoiceComparisonIdentify.VoiceComparisonVoiceRule>
                        val resultData = left.left()
                        val keyA = resultData.getField(rule.indexA) as String
                        val keyB = resultData.getField(rule.indexB) as String
                        var newRow = Row(7)
                        if (voiceKeys.contains(keyA) || voiceKeys.contains(keyB)) {
                            row.setField(5, resultData)
                            newRow = Row.project(row, (0 until 7).toList().toIntArray())
                        }
                        log.info("finally row:$newRow")
                        newRow
                    }
                    log.info("resultRows:$resultRows")
                    resultFuture.complete(resultRows)
                    log.info("async request voice engine successfully, $resultRows")
                } else {
                    log.error("async request voice engine failed.")
                    resultFuture.completeExceptionally(RuntimeException("async request voice engine failed."))
                }
            }

            override fun onFailure(call: Call, e: IOException) {
                val value = values[0]
                var retry = value.getField(8) as Int
                log.info("values[0]:$value")
                log.info("onFailure retry:$retry")
                if (retry >= 0) {
                    log.warn("http async request failure, retry count is $retry", e)
                    retry--
                    val newRows = values.map {
                        it.setField(8, retry)
                        it
                    }
                    log.info("onFailure newRows:$newRows")
                    asyncInvoke(newRows, resultFuture)
                } else {
                    log.error("http async request failure until max retry, start cancelling.", e)
                    call.cancel()
                }
            }
        }
    }
}
