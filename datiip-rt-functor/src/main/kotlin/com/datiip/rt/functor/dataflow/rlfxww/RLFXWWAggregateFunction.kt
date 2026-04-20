package com.datiip.rt.functor.dataflow.rlfxww

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.rlfxww.DirectionUtils.getDirection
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
 * created by YuKang Hu on 2020/7/30
 */
class RLFXWWAggregateFunction : KeyedProcessFunction<Tuple, RLFXWWCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(RLFXWWAggregateFunction::class.java)

    @Transient
    private lateinit var state: ValueState<RLFXWWAreaAndTime>

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<RLFXWWAreaAndTime> = ValueStateDescriptor("areaAndTime", RLFXWWAreaAndTime::class.java)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVo: RLFXWWCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVo.condition ?: return
            val rlfxwwAreaAndTime = state.value()
            state.update(RLFXWWAreaAndTime(collectVo.captureTime, collectVo.coreAreas, collectVo.extendedAreas, collectVo.directionFlowMap))
            if (collectVo.captureTime < rlfxwwAreaAndTime.updateTime) {
                return
            }

            var areaID = ""
            val previousCoreAreas: Set<String>? = rlfxwwAreaAndTime.coreAreas
            for (areaId in collectVo.coreAreas) {
                if (previousCoreAreas == null || !previousCoreAreas.contains(areaId)) {
                    areaID = areaId
                    collectVo.flowType = RLFXWWConstants.FlowType.IN
                    collectVo.areaType = RLFXWWConstants.AreaType.CORE
                    collectVo.direction = getDirection(collectVo.areaMap[areaId]?.getCenter()!!, collectVo.coord)
                }
            }
            if (previousCoreAreas != null) {
                for (areaId in previousCoreAreas) {
                    if (!collectVo.coreAreas.contains(areaId)) {
                        areaID = areaId
                        collectVo.flowType = RLFXWWConstants.FlowType.OUT
                        collectVo.areaType = RLFXWWConstants.AreaType.CORE
                        collectVo.direction = getDirection(collectVo.areaMap[areaId]?.getCenter()!!, collectVo.coord)
                    }
                }
            }
            val previousExtendedAreas: Set<String>? = rlfxwwAreaAndTime.extendedAreas
            if (collectVo.extendedAreas != null) {
                for (areaId in collectVo.extendedAreas!!) {
                    if (previousExtendedAreas == null || !previousExtendedAreas.contains(areaId)) {
                        areaID = areaId
                        collectVo.flowType = RLFXWWConstants.FlowType.IN
                        collectVo.areaType = RLFXWWConstants.AreaType.EXTENDED
                        collectVo.direction = getDirection(collectVo.areaMap[areaId]?.getCenter()!!, collectVo.coord)
                    }
                }
            }
            if (previousExtendedAreas != null) {
                for (areaId in previousExtendedAreas) {
                    if (collectVo.extendedAreas == null || !collectVo.extendedAreas!!.contains(areaId)) {
                        areaID = areaId
                        collectVo.flowType = RLFXWWConstants.FlowType.OUT
                        collectVo.areaType = RLFXWWConstants.AreaType.EXTENDED
                        collectVo.direction = getDirection(collectVo.areaMap[areaId]?.getCenter()!!, collectVo.coord)
                    }
                }
            }
            accumulate(rlfxwwAreaAndTime.directionFlowMap, collectVo.direction)
            out.collect(getSubWarningResult(collectVo, collectVo.directionFlowMap, areaID, condition))
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }


    private fun accumulate(accumulator: RLFXWWAggregateResult?, direction: Int) {
        var previousCount = 0
        if (accumulator?.directionFlowMap?.containsKey(direction)!!) {
            previousCount = accumulator.directionFlowMap[direction]!!
        }
        accumulator.directionFlowMap[direction] = previousCount + 1
    }

    private fun getSubWarningResult(collectVO: RLFXWWCollectorVo, directionFlowMap: RLFXWWAggregateResult?, areaID: String, rlfxwwCondition: RLFXWWCondition): Row {
        val flowType: Int = collectVO.flowType
        val areaType: Int = collectVO.areaType
        val tableData: Row = collectVO.tableData
        val captureTime: Long = collectVO.captureTime
        val direction: Int = collectVO.direction

        val north = directionFlowMap?.directionFlowMap?.get(RLFXWWConstants.Direction.NORTH) ?: 0
        val northEast = directionFlowMap?.directionFlowMap?.get(RLFXWWConstants.Direction.NORTHEAST) ?: 0
        val northWest = directionFlowMap?.directionFlowMap?.get(RLFXWWConstants.Direction.NORTHWEST) ?: 0
        val east = directionFlowMap?.directionFlowMap?.get(RLFXWWConstants.Direction.EAST) ?: 0
        val south = directionFlowMap?.directionFlowMap?.get(RLFXWWConstants.Direction.SOUTH) ?: 0
        val west = directionFlowMap?.directionFlowMap?.get(RLFXWWConstants.Direction.WEST) ?: 0
        val southEast = directionFlowMap?.directionFlowMap?.get(RLFXWWConstants.Direction.SOUTHEST) ?: 0
        val southWest = directionFlowMap?.directionFlowMap?.get(RLFXWWConstants.Direction.SOUTHWEST) ?: 0
        val unknown = directionFlowMap?.directionFlowMap?.get(RLFXWWConstants.Direction.UNKNOWN) ?: 0

        val resultData = Row(15)
        resultData.setField(0, collectVO.coord.toString())
        resultData.setField(1, captureTime)
        resultData.setField(2, flowType)
        resultData.setField(3, areaType)
        resultData.setField(4, direction)
        resultData.setField(5, areaID)
        resultData.setField(6, north)
        resultData.setField(7, northEast)
        resultData.setField(8, northWest)
        resultData.setField(9, east)
        resultData.setField(10, south)
        resultData.setField(11, west)
        resultData.setField(12, southEast)
        resultData.setField(13, southWest)
        resultData.setField(14, unknown)


        val result = Row(6)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, RowUtil.toTableData(tableData))
        result.setField(4, collectVO.tableName)
        result.setField(5, resultData)
        return result
    }

    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        if (timestamp >= state.value().updateTime + 12 * 60 * 60 * 1000) {
            state.clear()
        }
    }


}
