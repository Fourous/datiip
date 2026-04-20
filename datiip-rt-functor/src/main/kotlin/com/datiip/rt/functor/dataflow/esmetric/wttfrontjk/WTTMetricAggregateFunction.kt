package com.datiip.rt.functor.dataflow.esmetric.wttfrontjk

import com.datiip.rt.functor.dataflow.esmetric.AlarmLevel
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.common.state.StateTtlConfig
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.api.common.time.Time
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory

class WTTMetricAggregateFunction : KeyedProcessFunction<Tuple, WTTCollectorVo, Row>() {
    private val logger = LoggerFactory.getLogger(WTTMetricAggregateFunction::class.java)

    @Transient
    private lateinit var state: ValueState<WTTState>

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<WTTState> = ValueStateDescriptor("wttState", WTTState::class.java)
        val ttlConfig = StateTtlConfig.newBuilder(Time.minutes(5))
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .useProcessingTime()
            .build()
        descriptor.enableTimeToLive(ttlConfig)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVO: WTTCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            //val condition = collectVO.wttCondition ?: return
            var wttState = state.value()
            if (wttState == null) {
                wttState = WTTState()
                state.update(wttState)
            }
            val metricId = collectVO.metricId
            logger.info("====WTTMetricAggregateFunction11111111========metricId:$metricId========")
            logger.info("====WTTMetricAggregateFunction11111111========wttId11:${WTTId.IMSX2ReportInterfaceState.id}========")
            logger.info("====WTTMetricAggregateFunction11111111========wttId22:${WTTId.X3VoiceInterfaceState.id}========")
            if (metricId != WTTId.IMSX2ReportInterfaceState.id && metricId != WTTId.X3VoiceInterfaceState.id) {
                return
            }
            var metricDesc = ""
            var alarmString = ""
            if (metricId == WTTId.IMSX2ReportInterfaceState.id && collectVO.metricValue.toInt() == 1) {
                wttState.x2ReportFailCount += 1
                metricDesc = WTTId.IMSX2ReportInterfaceState.desc
                alarmString = if (wttState.x2ReportFailCount < 4) {
                    AlarmLevel.GeneralAlarm.desc
                } else {
                    when {
                        wttState.X2AlarmLevel != AlarmLevel.CriticalAlarm.desc -> {
                            wttState.X2AlarmLevel = AlarmLevel.CriticalAlarm.desc
                            AlarmLevel.CriticalAlarm.desc
                        }
                        else -> {
                            ""
                        }
                    }
                }
            }

            if (metricId == WTTId.X3VoiceInterfaceState.id && collectVO.metricValue.toInt() == 1) {
                wttState.x3VoiceFailCount += 1
                metricDesc = WTTId.X3VoiceInterfaceState.desc
                alarmString = if (wttState.x3VoiceFailCount < 4) {
                    AlarmLevel.GeneralAlarm.desc
                } else {
                    when {
                        wttState.X3AlarmLevel != AlarmLevel.CriticalAlarm.desc -> {
                            wttState.X3AlarmLevel = AlarmLevel.CriticalAlarm.desc
                            AlarmLevel.CriticalAlarm.desc
                        }
                        else -> {
                            ""
                        }
                    }
                }
            }
            logger.info("====WTTMetricAggregateFunction11111111111111========metricDesc:$metricDesc========alarmString:$alarmString===========")
            out.collect(getSubWarningResult(collectVO, metricDesc, alarmString))
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }


    private fun getSubWarningResult(collectVO: WTTCollectorVo, metricDesc: String, alarmStr: String): Row {

        val resultData = Row(3)
        resultData.setField(0, metricDesc)
        resultData.setField(1, alarmStr)
        resultData.setField(2, collectVO.beginTime)

        val result = Row(7)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, collectVO.tableDataString)
        result.setField(4, "wttfunctor")
        result.setField(5, resultData)
        result.setField(6, collectVO.recallDescribe)
        return result
    }

}
