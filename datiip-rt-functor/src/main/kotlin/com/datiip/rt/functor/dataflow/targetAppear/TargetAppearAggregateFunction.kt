package com.datiip.rt.functor.dataflow.targetAppear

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
class TargetAppearAggregateFunction : KeyedProcessFunction<Tuple, TargetAppearCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(TargetAppearAggregateFunction::class.java)

    @Transient
    private lateinit var state: ValueState<TargetAppearFlagAndTime>

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<TargetAppearFlagAndTime> = ValueStateDescriptor("targetAppearState", TargetAppearFlagAndTime::class.java)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVO: TargetAppearCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.condition ?: return
            logger.info("$collectVO")
            var flagAndTime = state.value()
            if(flagAndTime == null){
                flagAndTime = TargetAppearFlagAndTime()
                state.update(flagAndTime)
            }

            if (flagAndTime.captureTime == 0L) {
                flagAndTime.pushFlag = true
                flagAndTime.captureTime = collectVO.captureTime
            } else {
                val oldcapturetime: Long = flagAndTime.captureTime
                flagAndTime.captureTime = if (collectVO.captureTime > flagAndTime.captureTime) collectVO.captureTime else flagAndTime.captureTime
                flagAndTime.pushFlag = collectVO.captureTime - oldcapturetime > condition.leavetime
            }
            logger.info("${flagAndTime.captureTime}")
            logger.info("${flagAndTime.pushFlag}")
            if (flagAndTime.pushFlag) {
                val topictype: String = getTopicType(collectVO.tableName)
                out.collect(getSubWarningResult(collectVO, topictype, condition))
            }

        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }

    private fun getTopicType(tbname: String): String {
        when (tbname.toLowerCase()) {
            "dw_tb_4g_evt" -> return "1"
            "dw_tb_4g_sms" -> return "2"
            "dw_tb_4g_cdr"-> return "3"
            "dw_tb_evt" -> return "4"
            "dw_tb_sms" -> return "5"
            "dw_tb_cdr" -> return "6"
        }
        return "99"
    }

    private fun getSubWarningResult(collectVO: TargetAppearCollectorVo, topictype: String, targetAppearCondition: TargetAppearCondition): Row {
        val tableData: Row = collectVO.tableData
        val tableName: String = collectVO.tableName
        val captureTime: Long = collectVO.captureTime

        val resultData = Row(7)
        resultData.setField(0, targetAppearCondition.leavetimeStr)
        resultData.setField(1, captureTime)
        resultData.setField(2, collectVO.cgi.toString())
        resultData.setField(3,collectVO.latesarea)
        resultData.setField(4, collectVO.coord!!.longitude)
        resultData.setField(5, collectVO.coord!!.latitude)
        resultData.setField(6,topictype)

        val result = Row(6)
        result.setField(0, tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, RowUtil.toTableData(tableData))
        result.setField(4, "targetAppear")
        result.setField(5, resultData)
        logger.info("$result")
        return result
    }

    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        if (timestamp >= state.value().captureTime + 12 * 60 * 60 * 1000) {
            state.clear()
        }
    }
}
