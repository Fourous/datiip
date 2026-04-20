package com.datiip.rt.functor.dataflow.latestlocation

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
 * created by YuKang Hu on 2020/8/12
 */
class LatestLocationFunction : KeyedProcessFunction<Tuple, LatestLocationCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(LatestLocationFunction::class.java)

    @Transient
    private lateinit var state: ValueState<OldTime>

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<OldTime> = ValueStateDescriptor("timeState", OldTime::class.java)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVO: LatestLocationCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            var oldTime = state.value()
            if (oldTime == null) {
                oldTime = OldTime()
                state.update(oldTime)
            }
            val curCaptureTime = collectVO.captureTime
            val lastCaptureTime = oldTime.oldCaptureTime

            //延迟数据不更新
            if (curCaptureTime <= lastCaptureTime) {
                return
            }
            if(lastCaptureTime == 0L){
                oldTime.oldCaptureTime = curCaptureTime
            }
            //如果上次活动时间距离现在超过了2小时，则认为这2小时内不在本省,那么把当前话单时间设为到达本省时间
            if (curCaptureTime - lastCaptureTime > 2 * 60 * 60) {
                collectVO.arriveProvinceTime = curCaptureTime
            }

            out.collect(getSubWarningResult(collectVO))
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }

    private fun getSubWarningResult(collectVO: LatestLocationCollectorVo): Row {
        val tableData: Row = collectVO.tableData

        val resultData = Row(14)
        resultData.setField(0, collectVO.userNum)
        resultData.setField(1, collectVO.imsi)
        resultData.setField(2, collectVO.cgi)
        resultData.setField(3, collectVO.captureTime)
        resultData.setField(4, collectVO.lon)
        resultData.setField(5, collectVO.lat)
        resultData.setField(6, collectVO.geoHash)
        resultData.setField(7, collectVO.lbsCapturetime)
        resultData.setField(8, collectVO.lbsLon)
        resultData.setField(9, collectVO.lbsLat)
        resultData.setField(10, collectVO.lbsGeoHash)
        resultData.setField(11, collectVO.curArea)
        resultData.setField(12, collectVO.homeArea)
        resultData.setField(13, collectVO.arriveProvinceTime)


        val result = Row(6)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, RowUtil.toTableData(tableData))
        result.setField(4, "latestLocation")
        result.setField(5, resultData)
        return result
    }

    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        if (timestamp >= state.value().oldCaptureTime + 12 * 60 * 60 * 1000) {
            state.clear()
        }
    }
}
