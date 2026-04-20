package com.datiip.rt.functor.dataflow.rlmd

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.rlmd.RLMDConstants.subAreaType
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
 * created by ZhiHui Liu on 2020/8/11
 */
class RLMDAggregateFunction : KeyedProcessFunction<Tuple, RLMDCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(RLMDAggregateFunction::class.java)

    @Transient
    private lateinit var state: ValueState<RLMDAreaAndTime>

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<RLMDAreaAndTime> = ValueStateDescriptor("rlmdState", RLMDAreaAndTime::class.java)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVo: RLMDCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVo.condition ?: return
            val rlmdAreaAndTime = state.value()
            state.update(RLMDAreaAndTime(collectVo.captureTime, collectVo.cgiSubAreas, collectVo.coordSubAreas))
            if (collectVo.captureTime < rlmdAreaAndTime.updateTime) {
                return
            }
            val previousCgiSubAreas: Set<RLMDSubArea> = rlmdAreaAndTime.cgiSubAreas
            for (cgiSubArea in collectVo.cgiSubAreas) {
                if (!previousCgiSubAreas.contains(cgiSubArea)) {
                    collectVo.areaId = cgiSubArea.areaId!!
                    collectVo.inOut = RLMDConstants.InOutType.IN
                    collectVo.subAreaType = subAreaType.CGI
                    collectVo.subAreaId = collectVo.cgi.toString()
                }
            }
            for (subArea in previousCgiSubAreas) {
                if (!collectVo.cgiSubAreas.contains(subArea)) {
                    collectVo.areaId = subArea.areaId!!
                    collectVo.inOut = RLMDConstants.InOutType.OUT
                    collectVo.subAreaType = subAreaType.CGI
                    collectVo.subAreaId = subArea.subAreaId!!
                }
            }
            val previousCoordSubAreas: Set<RLMDSubArea> = rlmdAreaAndTime.coordSubAreas
            for (coordSubArea in collectVo.coordSubAreas) {
                if (!previousCoordSubAreas.contains(coordSubArea)) {
                    collectVo.areaId = coordSubArea.areaId!!
                    collectVo.inOut = RLMDConstants.InOutType.IN
                    collectVo.subAreaType = subAreaType.COORD
                    collectVo.subAreaId = (collectVo.coord.latitude * 10000).toString() + "_" + collectVo.coord.longitude * 10000
                }
            }
            for (subArea in previousCoordSubAreas) {
                if (!collectVo.coordSubAreas.contains(subArea)) {
                    collectVo.areaId = subArea.areaId!!
                    collectVo.inOut = RLMDConstants.InOutType.OUT
                    collectVo.subAreaType = subAreaType.COORD
                    collectVo.subAreaId = subArea.subAreaId!!
                }
            }
            accumulate(collectVo.accumulator, collectVo.subAreaId, collectVo.subAreaType, collectVo.inOutType)
            out.collect(getSubWarningResult(collectVo, collectVo.areaId, condition))
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }

    fun accumulate(accumulator: RLMDAggregateAccumulator?, subAreaId: String, subAreaType: Int, inOutType: Int) {
        val dataMap: MutableMap<String, Int> = when (subAreaType) {
            RLMDConstants.subAreaType.CGI -> {
                accumulator?.cgiAreaMap!!
            }
            else -> {
                accumulator?.coordAreaMap!!
            }
        }
        var previousCount = 0
        if (dataMap.containsKey(subAreaId)) {
            previousCount = dataMap[subAreaId]!!
        }
        val count: Int
        count = if (inOutType == RLMDConstants.InOutType.IN) {
            previousCount + 1
        } else {
            previousCount - 1
        }
        dataMap[subAreaId] = count
    }

    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        if (timestamp >= state.value().updateTime + 12 * 60 * 60 * 1000) {
            state.clear()
        }
    }

    private fun getSubWarningResult(collectVO: RLMDCollectorVo, areaID: String, rlmdCondition: RLMDCondition): Row {
        val tableData: Row = collectVO.tableData
        val captureTime: Long = collectVO.captureTime

        val resultData = Row(8)
        resultData.setField(0, collectVO.inOutType)
        resultData.setField(1, captureTime)
        resultData.setField(2, areaID)
        resultData.setField(3, collectVO.cgi.toString())
        resultData.setField(4, collectVO.coord.toString())
        resultData.setField(5, collectVO.subAreaId)
        resultData.setField(6, collectVO.subAreaType)
        resultData.setField(7, collectVO.inOut)

        val result = Row(6)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, RowUtil.toTableData(tableData))
        result.setField(4, collectVO.tableName)
        result.setField(5, resultData)
        return result
    }

}
