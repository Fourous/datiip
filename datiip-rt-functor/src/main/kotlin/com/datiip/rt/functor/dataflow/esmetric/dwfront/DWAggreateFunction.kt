package com.datiip.rt.functor.dataflow.esmetric.dwfront

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.esmetric.AlarmLevel
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.common.state.ListState
import org.apache.flink.api.common.state.ListStateDescriptor
import org.apache.flink.api.common.state.MapState
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.*
import kotlin.math.abs

class DWAggreateFunction : KeyedProcessFunction<Tuple, DWCollectorVo, Row>() {
    private val logger = LoggerFactory.getLogger(DWAggreateFunction::class.java)

    @Transient
    private lateinit var dwState: ValueState<DWState>
    @Transient
    private lateinit var state: MapState<String, Double>
    @Transient
    private lateinit var state1: MapState<String, Double>
    @Transient
    private lateinit var state2: MapState<String, Double>
    @Transient
    private lateinit var state3: MapState<String, Double>

    @Transient
    private lateinit var dayCount: MapState<String, Int>

    @Transient
    private lateinit var keySet: ListState<String>

    @Transient
    private lateinit var firstDataTime: MapState<String, Date>

    override fun open(parameters: Configuration) {
        val descriptor00: MapStateDescriptor<String, Double> = MapStateDescriptor("dwMetricValueCount00",
            TypeInformation.of(String::class.java), TypeInformation.of(Double::class.java))
        val descriptor11: MapStateDescriptor<String, Double> = MapStateDescriptor("dwMetricValueCount11",
            TypeInformation.of(String::class.java), TypeInformation.of(Double::class.java))
        val descriptor22: MapStateDescriptor<String, Double> = MapStateDescriptor("dwMetricValueCount22",
            TypeInformation.of(String::class.java), TypeInformation.of(Double::class.java))
        val descriptor33: MapStateDescriptor<String, Double> = MapStateDescriptor("dwMetricValueCount33",
            TypeInformation.of(String::class.java), TypeInformation.of(Double::class.java))
        val descriptor: ValueStateDescriptor<DWState> = ValueStateDescriptor("dwState", DWState::class.java)
        val descriptor4: MapStateDescriptor<String, Date> = MapStateDescriptor("dwWindowStartState", TypeInformation
            .of(String::class.java), TypeInformation.of(Date::class.java))
        val descriptorConut: MapStateDescriptor<String, Int> = MapStateDescriptor("dwMetricDayCount", TypeInformation
            .of(String::class.java), TypeInformation.of(Int::class.java))
        val keyDescriptor = ListStateDescriptor("dwKeys", TypeInformation.of(String::class.java))

        firstDataTime = runtimeContext.getMapState(descriptor4)
        dayCount = runtimeContext.getMapState(descriptorConut)
        dwState = runtimeContext.getState(descriptor)
        state = runtimeContext.getMapState(descriptor00)
        state1 = runtimeContext.getMapState(descriptor11)
        state2 = runtimeContext.getMapState(descriptor22)
        state3 = runtimeContext.getMapState(descriptor33)
        keySet = runtimeContext.getListState(keyDescriptor)
    }

    override fun processElement(collectVO: DWCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.dwCondition!!

            val metricDesc: String
            val alarmString: String
            val dwState1 = dwState.value()
            if (dwState1 == null) {
                val dwState2 = DWState()
                dwState.update(dwState2)
            }
            val currentStartDate = RowUtil.getCurrentDateFromTime(condition.timeNoStartM[collectVO.timeNo]!!)
            val currentEndDate = RowUtil.getCurrentDateFromTime(condition.timeNoEndM[collectVO.timeNo]!!)
            val interval = (currentEndDate.time - currentStartDate.time) / 1000L
            val key = getKeyString(ctx.currentKey)
            val firstDate = firstDataTime.get(key)
            val stateValue = state.get(key)
            val stateValue1 = state1.get(key)
            val stateValue2 = state2.get(key)
            val stateValue3 = state3.get(key)
            val num = dayCount.get(key)
            val keyIter = keySet.get()
            val keyIter2List = keyIter.toMutableList()
            if (keyIter2List.isNullOrEmpty()) {
                keyIter2List.add(key)
                keySet.update(keyIter2List)
            } else {
                if (!keyIter2List.contains(key)) {
                    keyIter2List.add(key)
                }
                keySet.update(keyIter2List)
            }
            if (firstDate == null) {
                firstDataTime.put(key, currentStartDate)
            }
            if (stateValue == null) {
                state.put(key, 0.0)
            }
            if (stateValue1 == null) {
                state1.put(key, 0.0)
            }
            if (stateValue2 == null) {
                state2.put(key, 0.0)
            }
            if (stateValue3 == null) {
                state3.put(key, 0.0)
            }
            if (num == null) {
                dayCount.put(key, 1)
            }
            ctx.timerService().registerProcessingTimeTimer(System.currentTimeMillis())

            logger.info("====DWAggreateFunction========metricId:${collectVO.metricId}========")
            when (collectVO.metricId) {
                DWMetricId.DataDelay.id -> {
                    val timeDelayMilli = collectVO.metricValue.toDouble()
                    if (timeDelayMilli > 500) {
                        metricDesc = DWMetricId.DataDelay.desc
                        alarmString = AlarmLevel.GeneralAlarm.desc
                    } else {
                        metricDesc = ""
                        alarmString = ""
                    }
                }
                DWMetricId.InputFlow.id -> {
                    val flowMB = collectVO.metricValue.toDouble()
                    if (flowMB == 0.0) {
                        metricDesc = DWMetricId.InputFlow.desc
                        alarmString = AlarmLevel.FatalAlarm.desc
                    } else {
                        val descAndAlarm = getDescAndAlarmByMetricValue(ctx, DWMetricId.InputFlow, collectVO, flowMB,
                            0.3, interval)
                        metricDesc = descAndAlarm.metricDesc
                        alarmString = descAndAlarm.alarmString
                    }
                }
                else -> {
                    return
                }
            }


            logger.info("====DWAggreateFunction========metricDesc:$metricDesc========alarmString:$alarmString===========")
            out.collect(getSubWarningResult(collectVO, metricDesc, alarmString))
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }

    private fun getDescAndAlarmByMetricValue(ctx: Context, dwMetricId: DWMetricId, collectVO: DWCollectorVo,
                                             metricValue: Double, momValue: Double, interval: Long): MetricDescAndAlarm {
        val key = getKeyString(ctx.currentKey)
        logger.info("====DWAggreateFunction===dwMetricId=====key:$key=======")
        val firstDate = firstDataTime.get(key)
        logger.info("====DWAggreateFunction===dwMetricId=====firstDate:$firstDate=======")
        val value0: Double
        val value1: Double
        val value2: Double
        val value3: Double
        //事件时间和当前时间相隔天数
        val days = RowUtil.differentDays(collectVO.beginTime, Date())
        //状态时间和当前时间相隔天数
        val differentDays = RowUtil.differentDays(Date(), firstDate)
        if (differentDays == days && differentDays == 0) {
            state.put(key, state.get(key) + metricValue)
            logger.info("====DWAggreateFunction===dwMetricId=====00  22state.get(key):${state.get(key)}=====collectVO.metricValue:${collectVO.metricValue}===")
            value1 = state1.get(key)
            value2 = state2.get(key)
            value3 = state3.get(key)
            value0 = state.get(key)
            logger.info("====DWAggreateFunction=====dwMetricId========================value0:$value0===")
        } else {
            value1 = state1.get(key)
            value2 = state2.get(key)
            value3 = state3.get(key)
            value0 = state.get(key)
        }

        logger.info("====DWAggreateFunction===dwMetricId=====value2220:$value0=======")
        logger.info("====DWAggreateFunction===dwMetricId=====value2221:$value1=======")
        logger.info("====DWAggreateFunction====dwMetricId====value2222:$value2=======")
        logger.info("====DWAggreateFunction====dwMetricId====value2223:$value3=======")
        val avg = (value1 + value2 + value3) / 3 / interval
        //val abs = abs(value0 - avg)
        logger.info("====DWAggreateFunction===dwMetricId=====avg:$avg=======")
        //logger.info("====DWAggreateFunction===dwMetricId=====abs:$abs=======")
        var metricDesc = ""
        var alarmString = ""
        val count = dayCount.get(key)
        logger.info("====DWAggreateFunction===dwMetricId=====count:$count=======")
        /*if (count == 4) {
            if (avg != 0.0) {
                if (abs / avg < 0.30) {
                    metricDesc = dwMetricId.desc
                    alarmString = AlarmLevel.CriticalAlarm.desc
                }
            } else {
                if (abs == 0.0) {
                    metricDesc = dwMetricId.desc
                    alarmString = AlarmLevel.CriticalAlarm.desc
                }
            }
        }*/

        return MetricDescAndAlarm(metricDesc, alarmString)
    }


    private fun getSubWarningResult(collectVO: DWCollectorVo, metricDesc: String, alarmStr: String): Row {

        val resultData = Row(3)
        resultData.setField(0, metricDesc)
        resultData.setField(1, alarmStr)
        resultData.setField(2, collectVO.beginTime)

        val result = Row(7)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, collectVO.tableDataString)
        result.setField(4, "dwfuntor")
        result.setField(5, resultData)
        result.setField(6, collectVO.recallDescribe)
        return result
    }

    private fun getKeyString(currentKey: Tuple): String {
        val missionID = currentKey.getField<String>(0)
        val metricId = currentKey.getField<String>(1)
        val timeNo = currentKey.getField<String>(2)
        return """${missionID}_${metricId}_$timeNo"""
    }

    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        val key = getKeyString(ctx.currentKey)
        logger.info("====onTimer========timestamp:$timestamp=======")
        logger.info("====onTimer========key:$key=======")
        val firstDate = firstDataTime.get(key)
        val firstTimestamp = firstDate.time
        logger.info("====onTimer========firstTimestamp:$firstTimestamp=======")
        val time = timestamp - firstTimestamp
        logger.info("====onTimer========time:$time=======")
        if (time == 24 * 60 * 60 * 1000L) {
            logger.info("====onTimer=============update state!!!========")
            val keyIter = keySet.get()
            keyIter.forEach {
                state3.put(it, state2.get(it))
                state2.put(it, state1.get(it))
                state1.put(it, state.get(it))
                state.put(it, 0.0)
                firstDataTime.put(it, Date())
                val getNum = dayCount.get(it)
                dayCount.put(it, getNum + 1)
            }
        }

    }

    data class MetricDescAndAlarm(
        val metricDesc: String,
        val alarmString: String
    )

}

