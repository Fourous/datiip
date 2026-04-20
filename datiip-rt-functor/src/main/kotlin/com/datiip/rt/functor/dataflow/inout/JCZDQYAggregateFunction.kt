/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

import com.datiip.rt.common.row.RowUtil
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
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneId

/**
 * created by Xiao Zeng on 2020/6/5
 */
class JCZDQYAggregateFunction : KeyedProcessFunction<Tuple, InOutAreaCollectorVo, Row>() {
    private val logger = LoggerFactory.getLogger(JCZDQYAggregateFunction::class.java)

    @Transient
    private lateinit var state: ValueState<InOutState>

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<InOutState> = ValueStateDescriptor("inoutValueState", InOutState::class.java)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVO: InOutAreaCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.condition ?: return
            var inOutState = state.value()
            if (inOutState == null) {
                inOutState = InOutState()
                state.update(inOutState)
            }
            val lastInOutAreaStatus: AreaStatus = inOutState.areaStatus
                ?: AreaStatus(AreaStatus.StatusType.OUT)
            val currentAreaStatus: AreaStatus = AreaStatusUtil.getAreaStatus(condition, collectVO.cgi!!, collectVO.coord!!)
            val captureTime = collectVO.captureTime

            inOutState.areaStatus = currentAreaStatus
            inOutState.captureTime = captureTime
            inOutState.cgi = collectVO.cgi
            inOutState.longitude = collectVO.coord!!.longitude
            inOutState.latitude = collectVO.coord!!.latitude
            logger.info("isInWarningTime:${isInWarningTime(captureTime, condition.timeList)}")
            if (!isInWarningTime(captureTime, condition.timeList)) {
                return
            }
            val result: InOutAreaWarningResult = getWarningResult(lastInOutAreaStatus, currentAreaStatus)
            logger.info("data area status: ${currentAreaStatus.statusType}")
            logger.info("inOutAreaWarningResult: $result")
            if (result === InOutAreaWarningResult.NONE) {
                return
            }
            logger.info("checkInOutType:${checkInOutType(condition.inOutType, result)}")
            if (!checkInOutType(condition.inOutType, result)) {
                return
            }
            val warningSpanTime: Long = condition.warningSpanTime
            logger.info("warningSpanTime: $warningSpanTime")
            logger.info("lastWarnTime:${inOutState.lastWarnTime}")
            if (warningSpanTime > 0 && inOutState != null && inOutState.lastWarnTime > 0 && captureTime - inOutState.lastWarnTime < warningSpanTime) {
                return
            }
            inOutState.lastWarnTime = captureTime

            val status = result.status
            val stayTime: Long = if (inOutState.captureTime == 0L) 0 else captureTime - inOutState.captureTime
            val lastCgi = if (inOutState.cgi != null) inOutState.cgi.toString() else ""
            val lastLon: Double = inOutState.longitude
            val lastLat: Double = inOutState.latitude
            val areaId: String? = if (StringUtils.equals(condition.inOutType, "1")) currentAreaStatus.areaID else lastInOutAreaStatus.areaID

            out.collect(getSubWarningResult(collectVO, condition, status, stayTime, lastCgi, lastLon, lastLat, areaId))
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }

    private fun checkInOutType(inOutType: String, result: InOutAreaWarningResult): Boolean {
        return when {
            StringUtils.isEmpty(inOutType) -> {
                true
            }
            inOutType == "1" -> {
                result === InOutAreaWarningResult.ENTER_BUFFER || result === InOutAreaWarningResult.ENTER_CORE
            }
            else -> {
                result === InOutAreaWarningResult.LEAVE_BUFFER || result === InOutAreaWarningResult.LEAVE_CORE
            }
        }
    }

    private fun isInWarningTime(captureTime: Long, timeList: List<JCZDQYEffectiveTime>?): Boolean {
        if (timeList == null || timeList.isEmpty()) {
            return true
        }
        val captureDateTime = LocalDateTime.ofInstant(Instant.ofEpochMilli(captureTime), ZoneId.systemDefault())
        val captureLocalTime = captureDateTime.toLocalTime()
        for (time in timeList) {
            val beginTime = time.beginTime
            val endTime = time.endTime
            if (captureLocalTime.isAfter(beginTime) && captureLocalTime.isBefore(endTime)) {
                return true
            }
        }
        return false
    }

    private fun getWarningResult(lastInOutAreaStatus: AreaStatus, currentInOutAreaStatus: AreaStatus): InOutAreaWarningResult {
        if (currentInOutAreaStatus == lastInOutAreaStatus) {
            return InOutAreaWarningResult.NONE
        }
        when (currentInOutAreaStatus.statusType) {
            AreaStatus.StatusType.CORE -> return InOutAreaWarningResult.ENTER_CORE
            AreaStatus.StatusType.BUFFER -> return InOutAreaWarningResult.ENTER_BUFFER
            AreaStatus.StatusType.OUT -> {
                if (lastInOutAreaStatus.statusType === AreaStatus.StatusType.CORE) {
                    return InOutAreaWarningResult.LEAVE_CORE
                }
                if (lastInOutAreaStatus.statusType === AreaStatus.StatusType.BUFFER) {
                    return InOutAreaWarningResult.LEAVE_BUFFER
                }
            }
        }
        return InOutAreaWarningResult.NONE
    }

    private fun getSubWarningResult(
        collectVO: InOutAreaCollectorVo,
        ljyjCondition: JCZDQYCondition,
        status: String,
        stayTime: Long,
        lastCgi: String,
        lastLon: Double,
        lastLat: Double,
        areaID: String?
    ): Row {
        val tableData: Row = collectVO.tableData
        val captureTime: Long = collectVO.captureTime

        val resultData = Row(8)
        resultData.setField(0, ljyjCondition.inOutType)
        resultData.setField(1, captureTime)
        resultData.setField(2, areaID)
        resultData.setField(3, status)
        resultData.setField(4, stayTime)
        resultData.setField(5, lastCgi)
        resultData.setField(6, lastLon)
        resultData.setField(7, lastLat)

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
        if (timestamp >= state.value().captureTime + 12 * 60 * 60 * 1000) {
            state.clear()
        }
    }
}
