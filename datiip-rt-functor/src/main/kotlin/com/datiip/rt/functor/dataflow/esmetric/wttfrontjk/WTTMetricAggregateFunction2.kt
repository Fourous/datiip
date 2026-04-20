package com.datiip.rt.functor.dataflow.esmetric.wttfrontjk

import com.datiip.rt.functor.dataflow.esmetric.AlarmLevel
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.common.state.MapState
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.state.StateTtlConfig
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.api.common.time.Time
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import kotlin.math.abs

class WTTMetricAggregateFunction2 : ProcessWindowFunction<WTTCollectorVo, Row, Tuple, TimeWindow>() {

    private val logger = LoggerFactory.getLogger(WTTMetricAggregateFunction2::class.java)

    @Transient
    private lateinit var state: MapState<String, Double>
    @Transient
    private lateinit var state1: MapState<String, Double>
    @Transient
    private lateinit var state2: MapState<String, Double>
    @Transient
    private lateinit var state3: MapState<String, Double>

    @Transient
    private lateinit var windowStartState: MapState<String, Long>

    override fun open(parameters: Configuration) {
        val descriptor: MapStateDescriptor<String, Double> = MapStateDescriptor("metricValueCount", TypeInformation.of(String::class.java), TypeInformation.of(Double::class.java))
        val descriptor2: MapStateDescriptor<String, Long> = MapStateDescriptor("windowStartState", TypeInformation.of(String::class.java), TypeInformation.of(Long::class.java))
        /*val ttlConfig = StateTtlConfig.newBuilder(Time.days(4))
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .useProcessingTime()
            .build()
        descriptor.enableTimeToLive(ttlConfig)*/
        state = runtimeContext.getMapState(descriptor)
        state1 = runtimeContext.getMapState(descriptor)
        state2 = runtimeContext.getMapState(descriptor)
        state3 = runtimeContext.getMapState(descriptor)
        windowStartState = runtimeContext.getMapState(descriptor2)
    }

    override fun process(key: Tuple, ctx: Context, collectorVo: MutableIterable<WTTCollectorVo>, out: Collector<Row>) {
        try {
            //val condition = collectVO.wttCondition ?: return
            val metricDesc: String
            val alarmString: String
            logger.info("====WTTMetricAggregateFunction222========key:$key=======key(1):${key.getField<String>(1)}=======")
            when (key.getField<String>(1)) {
                WTTId.X3DataCount.id -> {
                    val descAndAlarm = getMetricDescAndAlarm(key.getField<String>(2), WTTId.X3DataCount, collectorVo, ctx)
                    metricDesc = descAndAlarm.metricDesc
                    alarmString = descAndAlarm.alarmString
                }
                WTTId.X3VoiceCount.id -> {
                    val descAndAlarm = getMetricDescAndAlarm(key.getField<String>(2), WTTId.X3VoiceCount, collectorVo, ctx)
                    metricDesc = descAndAlarm.metricDesc
                    alarmString = descAndAlarm.alarmString
                }
                WTTId.X3VoiceFileCount.id -> {
                    val descAndAlarm = getMetricDescAndAlarm(key.getField<String>(2), WTTId.X3VoiceFileCount, collectorVo, ctx)
                    metricDesc = descAndAlarm.metricDesc
                    alarmString = descAndAlarm.alarmString
                }
                else -> {
                    return
                }
            }
            val wttCollectorVo = collectorVo.toList()[0]
            logger.info("====WTTMetricAggregateFunction222========metricDesc222:$metricDesc========alarmString222:$alarmString===========")
            out.collect(getSubWarningResult(wttCollectorVo, metricDesc, alarmString))
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }

    }

    private fun getSubWarningResult(wttCollectorVo: WTTCollectorVo, metricDesc: String, alarmStr: String): Row {
        val resultData = Row(2)
        resultData.setField(0, metricDesc)
        resultData.setField(1, alarmStr)

        val result = Row(7)
        result.setField(0, wttCollectorVo.tableName)
        result.setField(1, wttCollectorVo.modelID)
        result.setField(2, wttCollectorVo.missionID)
        result.setField(3, "")
        result.setField(4, "wttfunctor")
        result.setField(5, resultData)
        result.setField(6, wttCollectorVo.recallDescribe)
        return result
    }

    private fun getMetricDescAndAlarm(neName: String, wttId: WTTId, collectorVo: MutableIterable<WTTCollectorVo>, ctx: Context): MetricDescAndAlarm {
        val key = wttId.id + "_" + neName
        val windowStart = windowStartState.get(key)
        logger.info("====WTTMetricAggregateFunction222========windowStart:$windowStart=======")
        logger.info("====WTTMetricAggregateFunction222========collectorVo size:${collectorVo.count()}=======")
        var value0: Double
        var value1: Double
        var value2: Double
        var value3: Double
        if (windowStart == null) {
            windowStartState.put(key, ctx.window().start)
            var value = 0.0
            collectorVo.forEach {
                value += it.metricValue
            }
            logger.info("====WTTMetricAggregateFunction222========value111:$value=======")
            state.put(key, value)
            state1.put(key, 0.0)
            state2.put(key, 0.0)
            state3.put(key, 0.0)
            value0 = value
            value1 = 0.0
            value2 = 0.0
            value3 = 0.0
        } else {
            value1 = state.get(key) ?: 0.0
            value2 = state1.get(key) ?: 0.0
            value3 = state2.get(key) ?: 0.0
            state3.put(key, state2.get(key))
            state2.put(key, state1.get(key))
            state1.put(key, state.get(key))
            var value = 0.0
            collectorVo.forEach {
                value += it.metricValue
            }
            state.put(key, value)
            value0 = value
            /*if (windowStart == ctx.window().start) {
                state3.put(wttId.id, state2.get(wttId.id))
                state2.put(wttId.id, state1.get(wttId.id))
                state1.put(wttId.id, state.get(wttId.id))
                value1 = state.get(wttId.id) ?: 0.0
                value2 = state1.get(wttId.id) ?: 0.0
                value3 = state2.get(wttId.id) ?: 0.0
                var value = 0.0
                collectorVo.forEach {
                    value += it.metricValue
                }
                state.put(wttId.id, value)
                value0 = value
            }

            if (windowStart + 24 * 60 * 60 * 1000 == ctx.window().start) {
                state1.put(wttId.id, state.get(wttId.id))
                var value = 0.0
                collectorVo.forEach {
                    value += it.metricValue
                }
                state.put(wttId.id, value)
                value0 = value
                value1 = 0.0
                value2 = 0.0
                value3 = 0.0
            }
            if (windowStart + 2 * 24 * 60 * 60 * 1000 == ctx.window().start) {
                state2.put(wttId.id, state1.get(wttId.id))
                state1.put(wttId.id, state.get(wttId.id))
                var value = 0.0
                collectorVo.forEach {
                    value += it.metricValue
                }
                state.put(wttId.id, value)
            }
            if (windowStart + 3 * 24 * 60 * 60 * 1000 == ctx.window().start) {
                state3.put(wttId.id, state2.get(wttId.id))
                state2.put(wttId.id, state1.get(wttId.id))
                state1.put(wttId.id, state.get(wttId.id))
                var value = 0.0
                collectorVo.forEach {
                    value += it.metricValue
                }
                state.put(wttId.id, value)
                windowStartState.put(wttId.id, ctx.window().start)
            }*/
        }


        logger.info("====WTTMetricAggregateFunction222========value2220:$value0=======")
        logger.info("====WTTMetricAggregateFunction222========value2221:$value1=======")
        logger.info("====WTTMetricAggregateFunction222========value2222:$value2=======")
        logger.info("====WTTMetricAggregateFunction222========value2223:$value3=======")
        val avg = (value1 + value2 + value3) / 3
        val abs = abs(value0 - avg)
        logger.info("====WTTMetricAggregateFunction222========avg:$avg=======")
        logger.info("====WTTMetricAggregateFunction222========abs:$abs=======")
        val metricDesc = wttId.desc
        var alarmString = ""
        if (avg != 0.0) {
            if (abs / avg > 0.50) {
                alarmString = AlarmLevel.CriticalAlarm.desc
            }
        } else {
            if (abs > 0.0) {
                alarmString = AlarmLevel.CriticalAlarm.desc
            }
        }
        return MetricDescAndAlarm(metricDesc, alarmString)
    }

    data class MetricDescAndAlarm(
        val metricDesc: String,
        val alarmString: String
    )
}
