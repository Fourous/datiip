package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.commons.lang3.StringUtils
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
 * created by YuKang Hu on 2020/7/21
 */
class DDLKAggregateFunction : KeyedProcessFunction<Tuple, DDLKInOutCollectorVo, Row>() {
    private val logger = LoggerFactory.getLogger(DDLKAggregateFunction::class.java)

    @Transient
    private lateinit var state: ValueState<DDLKAreaCodeTimeDestination>

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<DDLKAreaCodeTimeDestination> = ValueStateDescriptor("inoutState", DDLKAreaCodeTimeDestination::class.java)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVO: DDLKInOutCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.condition ?: return
            val ddlkAreaCodeTimeDestination = state.value()
            state.update(DDLKAreaCodeTimeDestination(collectVO.curArea, collectVO.atDestination, collectVO.coord!!, collectVO.captureTime, collectVO.areaCode!!, collectVO.cgi!!))
            if (collectVO.coord!!.longitude.equals(-1)) {
                println("")
            }
            if (!validArea(collectVO.curArea)) return
            val resultType: String? = condition.destination?.type?.value
            if (ddlkAreaCodeTimeDestination.captureTime == 0L && condition.filterArriveLeaveBegin) { //从全网人最新位置库获取信息
                val telLocation: TelLocation? = LatestLocationUtils.instance?.getLocation(collectVO.userNum)
                if (telLocation != null) {
                    ddlkAreaCodeTimeDestination.captureTime = telLocation.capturetime
                    ddlkAreaCodeTimeDestination.curArea = telLocation.curArea!!
                    ddlkAreaCodeTimeDestination.coord = Coord(telLocation.lon, telLocation.lat)
                    ddlkAreaCodeTimeDestination.cgi = telLocation.cgi?.let { Cgi.fromString(it) }!!
                    ddlkAreaCodeTimeDestination.atDestination = condition.destination!!.isAtDestination(ddlkAreaCodeTimeDestination.coord, ddlkAreaCodeTimeDestination.curArea)
                    when (resultType) {
                        "district" -> {
                            val vo: DistrictVo? = DistrictManager.instance.getDistrictVo(ddlkAreaCodeTimeDestination.curArea, ddlkAreaCodeTimeDestination.coord)
                            ddlkAreaCodeTimeDestination.areaCode = vo?.id as String
                        }
                        "province" -> ddlkAreaCodeTimeDestination.areaCode = DistrictManager.instance.getProvinceByCityCode(ddlkAreaCodeTimeDestination.curArea)
                        else -> ddlkAreaCodeTimeDestination.areaCode = ddlkAreaCodeTimeDestination.curArea
                    }
                }
            }
            if (isDrift(ddlkAreaCodeTimeDestination.coord, collectVO.coord, ddlkAreaCodeTimeDestination.captureTime, collectVO.captureTime)) {
                return
            }

            collectVO.atDestination = condition.destination.isAtDestination(collectVO.coord!!, collectVO.curArea)
            if (collectVO.atDestination == ddlkAreaCodeTimeDestination.atDestination) {
                return
            }
            if (condition.arriveLeaveType === ArriveLeaveEnum.Arrive && !collectVO.atDestination ||
                condition.arriveLeaveType === ArriveLeaveEnum.Leave && collectVO.atDestination) {
                return
            }
            out.collect(getSubResult(collectVO, condition))
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }

    private fun getSubResult(collectVO: DDLKInOutCollectorVo, mbddlkCondition: MBDDLKCondition): Row {
        val tableData: Row = collectVO.tableData
        val captureTime: Long = collectVO.captureTime

        val resultData = Row(7)
        resultData.setField(0, mbddlkCondition.arriveLeaveType)
        resultData.setField(1, captureTime)
        resultData.setField(2, collectVO.userNum)
        resultData.setField(3, collectVO.areaCode)
        resultData.setField(4, collectVO.curArea)
        resultData.setField(5, collectVO.coord?.toString() ?: "")
        resultData.setField(6, collectVO.cgi?.toString() ?: "")

        val result = Row(6)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, RowUtil.toTableData(tableData))
        result.setField(4, collectVO.tableName)
        result.setField(5, resultData)
        return result
    }

    private fun validArea(area: String): Boolean { //过滤curarea为空的数据
        return !(StringUtils.isEmpty(area) || StringUtils.equals(area, "0") || StringUtils.equals(area, "00"))
    }

    //判断是否漂移坐标
    private fun isDrift(lastCoord: Coord?, currentCoord: Coord?, lastTime: Long, currentTime: Long): Boolean { //如果前后相差大于5分钟不处理
        val timeSpan = currentTime - lastTime
        if (timeSpan > 5 * 60 || timeSpan < 0) {
            return false
        }
        if (lastCoord != null && currentCoord != null) {
            val distence = MapUtil.getRealDistance(lastCoord, currentCoord)
            //如果相差40公里以上剔除
            if (distence > 40000) {
                return true
            }
        }
        return false
    }

    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        if (timestamp >= state.value().captureTime + 12 * 60 * 60 * 1000) {
            state.clear()
        }
    }
}
