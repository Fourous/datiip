package com.datiip.rt.functor.dataflow.voiceInLidKws

import com.datiip.rt.functor.dataflow.async.http.CacheHttpAsyncFunction
import com.datiip.rt.functor.dataflow.voiceComparison.RequestBody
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
 * created by YuKang Hu on 2021/5/20
 */
class InLidKwsWindowFunction : CacheHttpAsyncFunction<InLidKwsRule>() {
    private val logger = LoggerFactory.getLogger(InLidKwsWindowFunction::class.java)

    override fun getMissionUrl(values: List<Row>, rule: InLidKwsRule): String {
        logger.info("rule.engineUrl:${rule.engineUrl}")
        return rule.engineUrl
    }

    override fun timeout(inputs: List<Row>, resultFuture: ResultFuture<Row>) {
        logger.info("timeout rows:$inputs")
        val input = inputs[0]
        logger.info("timeout row[0]:$input")
        var retry = input.getField(7) as Int
        logger.info("retry:$retry")
        if (retry >= 0) {
            logger.warn("http async request timeout, retry count is $retry")
            retry--
            val newRows = inputs.map {
                it.setField(7, retry)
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
        val msg: String,
        val detail: String? = null,
        /* 结果数据，异常情况下服务端可能返回null */
        val data: List<ResponseData>? = null
    ) {
        override fun toString(): String {
            return "ResponseBody(opid='$opid', status=$status, count=$count, msg='$msg', detail='$detail', data=$data)"
        }
    }

    data class ResponseData(
        val engineServiceId: String? = "",
        val keyA: String? = "",
        val keyB: String? = "",
        val keyTypeA: String? = "",
        val keyTypeB: String? = "",
        val relateNumA: String? = "",
        val relateNumB: String? = "",
        val score: Float? = 0F
    ) {
        override fun toString(): String {
            return "ResponseData(engineServiceId='$engineServiceId', keyA='$keyA', keyB='$keyB', keyTypeA='$keyTypeA', keyTypeB='$keyTypeB', relateNumA='$relateNumA', relateNumB='$relateNumB', score=$score)"
        }
    }

    data class Result(
        val memo: String,
        val result: ResponseBody,
        val status: Int
    ) {
        override fun toString(): String {
            return "Result(memo='$memo', result=$result, status=$status)"
        }
    }

    override fun getRequestBody(values: List<Row>, rule: InLidKwsRule): String {

        logger.info("generate http request body for testing. $values")
        val inLidKws = rule.inLidKws
        logger.info("rule.inLidKws:${rule.inLidKws}")
        val voiceKeySet = mutableSetOf<String>()
        val voiceKeys = values.forEach { value ->
            @Suppress("UNCHECKED_CAST")
            val left = value.getField(5) as Either.Left<Row, InLidKwsRule>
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
        val inLidKwsSet = mutableSetOf<String>()
        inLidKws.forEach {
            if (!inLidKwsSet.contains(it.ilid)) {
                inLidKwsSet.add(it.ilid)
            }
        }
        val inlidKws = inLidKwsSet.joinToString(",")
        logger.info("all voiceKey:$voiceKey")
        logger.info("vpIds:$inlidKws")
        val reqData = RequestBody("", "923_TB_CDR", "", voiceKey, inlidKws)
        logger.info("reqData:$reqData")
        return objectMapper.writeValueAsString(reqData)
    }

    override fun callback(values: List<Row>, resultFuture: ResultFuture<Row>, rule: InLidKwsRule): Callback {
        logger.info("callback values:$values")
        val rows = values
        return object : Callback {

            private val log = LoggerFactory.getLogger(InLidKwsWindowFunction::class.java)
            private val mapper: ObjectMapper = ObjectMapper().registerKotlinModule()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

            override fun onResponse(call: Call, response: Response) {
                val requestBody = response.request().body()
                if (response.isSuccessful) {
                    val respStr = response.body()?.string()
                        ?: error("Response body is null, request info: $requestBody")
                    log.info("respStr:$respStr")
                    val result = mapper.readValue(respStr, Result::class.java)
                    val respBody = result.result
                    //val respBody = mapper.readValue(respStr, ResponseBody::class.java)
                    log.info("respBody:$respBody")
                    val targetMap = mutableMapOf<ResponseData, InLidKwsPrint>()
                    respBody.data?.forEach { resp ->
                        val task = rule.inLidKws.firstOrNull { it.ilid == resp.keyB }
                        if (task != null && resp.score != null && resp.score.compareTo(task.score!!) > 0) {
                            targetMap[resp] = task
                        }
                    }
                    log.info("targetMap:$targetMap")
                    if (targetMap.isEmpty()) {
                        return
                    }
                    val voiceKeys = targetMap.keys.map {
                        it.keyA
                    }
                    val resultRows = rows.map { row ->
                        @Suppress("UNCHECKED_CAST")
                        val left = row.getField(5) as Either.Left<Row, InLidKwsRule>
                        val resultData = left.left()
                        val keyA = resultData.getField(rule.indexA) as String
                        val keyB = resultData.getField(rule.indexB) as String
                        var newRow = Row(6)
                        if (voiceKeys.contains(keyA) || voiceKeys.contains(keyB)) {
                            row.setField(5, resultData)
                            newRow = Row.project(row, (0 until 6).toList().toIntArray())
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
                var retry = value.getField(7) as Int
                log.info("values[0]:$value")
                log.info("onFailure retry:$retry")
                if (retry >= 0) {
                    log.warn("http async request failure, retry count is $retry", e)
                    retry--
                    val newRows = values.map {
                        it.setField(7, retry)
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
