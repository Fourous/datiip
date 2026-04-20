package com.datiip.rt.functor.dataflow.gjz

import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory

/**
 * created by YuKang Hu on 2020/7/29
 */
class GJZAggregateFunction : KeyedProcessFunction<Tuple, GJZCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(GJZAggregateFunction::class.java)

    override fun processElement(collectVo: GJZCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVo.condition ?: return

            var areaId: String
            val keyWordList = condition.matchers
            if (keyWordList.size == 0) {
                return
            }
            logger.info("areabk:${condition.areabk}")
            if(!condition.areabk){
                for (keywordMatcher in keyWordList) {
                    if (keywordMatcher.matches(collectVo.message)) {
                        //关键字中标
                        val expression = keywordMatcher.getExpression()
                        val matchedWords = keywordMatcher.getMatchedWords()
                        out.collect(getSubWarningResult(collectVo, condition, "", collectVo.message, expression, matchedWords))
                    }
                }
            }else{
                if(condition.cgiAreas.isNullOrEmpty()){
                    for (keywordMatcher in keyWordList) {
                        if (keywordMatcher.matches(collectVo.message)) {
                            //关键字中标
                            val expression = keywordMatcher.getExpression()
                            val matchedWords = keywordMatcher.getMatchedWords()
                            out.collect(getSubWarningResult(collectVo, condition, "", collectVo.message, expression, matchedWords))
                        }
                    }
                }else{
                    for (area in condition.cgiAreas) {
                        if (area.isInCoreArea(collectVo.cgi!!) || area.isInBufferArea(collectVo.cgi!!)) {
                            areaId = area.areaID
                            for (keywordMatcher in keyWordList) {
                                logger.info("areaId:$areaId")
                                if (areaId.isNotEmpty() && keywordMatcher.matches(collectVo.message)) {
                                    //关键字中标
                                    val expression = keywordMatcher.getExpression()
                                    val matchedWords = keywordMatcher.getMatchedWords()
                                    out.collect(getSubWarningResult(collectVo, condition, areaId, collectVo.message, expression, matchedWords))
                                }
                            }
                        }
                    }
                }

            }

        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }

    private fun getSubWarningResult(collectVo: GJZCollectorVo, gjzCondition: GJZCondition, areaId: String, content: String, rxpression: String, matchedWords: String): Row {
        val resultData = Row(6)
        resultData.setField(0, gjzCondition.areabk)
        resultData.setField(1, collectVo.warningTime)
        resultData.setField(2, areaId)
        resultData.setField(3, content)
        resultData.setField(4, rxpression)
        resultData.setField(5, matchedWords)

        val result = Row(6)
        result.setField(0, collectVo.tableName)
        result.setField(1, collectVo.modelID)
        result.setField(2, collectVo.missionID)
        result.setField(3, collectVo.tableDataStr)
        result.setField(4, "gjzyj")
        result.setField(5, resultData)
        return result
    }

}
