package com.datiip.rt.functor.dataflow.ymgdqtl

import com.datiip.rt.common.row.RowUtil
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory

/**
 * created by YuKang Hu on 2020/8/4
 */
class YMGDQTLAggregateFunction : KeyedProcessFunction<Tuple, YMGDQTLCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(YMGDQTLAggregateFunction::class.java)

    @Transient
    private lateinit var state: ValueState<YMGDQTLSid>

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<YMGDQTLSid> = ValueStateDescriptor("inoutState", YMGDQTLSid::class.java)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVO: YMGDQTLCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.condition ?: return
            var ymgdqtl = state.value()
            if (ymgdqtl == null) {
                ymgdqtl = YMGDQTLSid()
                state.update(ymgdqtl)
            }
            ymgdqtl.captureTime = collectVO.captureTime
            if (!ymgdqtl.sids.contains(collectVO.sid)) {
                ymgdqtl.isNewSid = true
                ymgdqtl.sids.add(collectVO.sid)
            } else {
                ymgdqtl.isNewSid = false
            }
            val iterator = condition.userNumsAndArea.entries.iterator()
            val keySet = mutableSetOf<String>()
            while (iterator.hasNext()) {
                val entry = iterator.next()
                keySet.add(entry.key)
            }
            if (ymgdqtl.isNewSid) {
                if(!condition.areabk){
                    logger.info("areabk:${condition.areabk}")
                    if(condition.userNumsAndArea[collectVO.userNum]!!.contains(collectVO.relateHomeAC) && keySet.contains(collectVO.userNum)){
                        out.collect(getSubWarningResult(collectVO, condition, ""))
                    }
                }else{

                    if(keySet.contains(collectVO.userNum)&&condition.userNumsAndArea[collectVO.userNum]!!.contains(collectVO.relateHomeAC)&& condition.areas.isNotEmpty()){
                        var areaid = ""
                        for (area in condition.areas) {
                            if (area.isInCoreArea(collectVO.cgi!!)) {
                                areaid = area.areaID
                            }
                        }
                        if(areaid.isNotEmpty()){
                            out.collect(getSubWarningResult(collectVO, condition, areaid))
                        }
                    }

                    var areaId = ""
                    for (area in condition.areas) {
                        if (area.isInCoreArea(collectVO.cgi!!) ) {
                            areaId = area.areaID
                        }
                    }
                    if(condition.areainfoSet.contains(collectVO.homeArea) || (condition.areainfoSet.contains(collectVO.relateHomeAC) && areaId.isNotBlank())){
                        out.collect(getSubWarningResult(collectVO, condition, areaId))
                    }
                }
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }


    private fun getSubWarningResult(collectVO: YMGDQTLCollectorVo, ymgdqtlCondition: YMGDQTLCondition, areaId: String): Row {
        val tableData: Row = collectVO.tableData
        val captureTime: Long = collectVO.captureTime

        val resultData = Row(8)
        resultData.setField(0, ymgdqtlCondition.areainfo)
        resultData.setField(1, captureTime)
        resultData.setField(2, collectVO.homeArea)
        resultData.setField(3, collectVO.relateHomeAC)
        resultData.setField(4, collectVO.userNum)
        resultData.setField(5, areaId)
        resultData.setField(6, collectVO.cgi.toString())
        resultData.setField(7, collectVO.sid)

        val result = Row(6)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, RowUtil.toTableData(tableData))
        result.setField(4, "ymgdqtl")
        result.setField(5, resultData)
        return result
    }

    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        if (timestamp >= state.value().captureTime + 12 * 60 * 60 * 1000) {
            state.clear()
        }
    }
}
