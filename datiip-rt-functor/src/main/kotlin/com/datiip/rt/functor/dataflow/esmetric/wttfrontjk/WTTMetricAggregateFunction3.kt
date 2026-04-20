package com.datiip.rt.functor.dataflow.esmetric.wttfrontjk

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.esmetric.AlarmLevel
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.common.state.ListState
import org.apache.flink.api.common.state.ListStateDescriptor
import org.apache.flink.api.common.state.MapState
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.*
import kotlin.math.abs

class WTTMetricAggregateFunction3 : KeyedProcessFunction<Tuple, WTTCollectorVo, Row>() {
    private val logger = LoggerFactory.getLogger(WTTMetricAggregateFunction3::class.java)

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
        val descriptor: MapStateDescriptor<String, Double> = MapStateDescriptor("metricValueCount00", TypeInformation.of(String::class.java), TypeInformation.of(Double::class.java))
        val descriptor1: MapStateDescriptor<String, Double> = MapStateDescriptor("metricValueCount11", TypeInformation.of(String::class.java), TypeInformation.of(Double::class.java))
        val descriptor2: MapStateDescriptor<String, Double> = MapStateDescriptor("metricValueCount22", TypeInformation.of(String::class.java), TypeInformation.of(Double::class.java))
        val descriptor3: MapStateDescriptor<String, Double> = MapStateDescriptor("metricValueCount33", TypeInformation.of(String::class.java), TypeInformation.of(Double::class.java))
        val descriptor4: MapStateDescriptor<String, Date> = MapStateDescriptor("windowStartState", TypeInformation.of(String::class.java), TypeInformation.of(Date::class.java))
        val descriptorConut: MapStateDescriptor<String, Int> = MapStateDescriptor("metricDayCount", TypeInformation.of(String::class.java), TypeInformation.of(Int::class.java))
        val keyDescriptor = ListStateDescriptor("keys", TypeInformation.of(String::class.java))

        state = runtimeContext.getMapState(descriptor)
        state1 = runtimeContext.getMapState(descriptor1)
        state2 = runtimeContext.getMapState(descriptor2)
        state3 = runtimeContext.getMapState(descriptor3)
        firstDataTime = runtimeContext.getMapState(descriptor4)
        dayCount = runtimeContext.getMapState(descriptorConut)
        keySet = runtimeContext.getListState(keyDescriptor)
    }

    override fun processElement(collectVO: WTTCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.wttCondition ?: return
            val metricDesc: String
            val alarmString: String
            val currentStartDate = RowUtil.getCurrentDateFromTime(condition.timeNoStartM[collectVO.timeNo]!!)
            logger.info("====WTTMetricAggregateFunction33======collectVO.metricValue:${collectVO.metricValue}==========")
            if(collectVO.metricId == WTTId.X3DataCount.id || collectVO.metricId == WTTId.X3VoiceCount.id || collectVO.metricId == WTTId.X3VoiceFileCount.id){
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
                    if(!keyIter2List.contains(key)){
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
            }
            ctx.timerService().registerProcessingTimeTimer(System.currentTimeMillis())
            val inTimeScope = RowUtil.isTimeInTimeScope(condition.timeNoStartM[collectVO.timeNo]!!, condition.timeNoEndM[collectVO.timeNo]!!, collectVO.beginTime)
            if (!inTimeScope) {
                return
            } else {
                when (collectVO.metricId) {
                    WTTId.X3DataCount.id -> {
                        val descAndAlarm = getMetricDescAndAlarm(ctx, WTTId.X3DataCount, collectVO)
                        metricDesc = descAndAlarm.metricDesc
                        alarmString = descAndAlarm.alarmString
                    }
                    WTTId.X3VoiceCount.id -> {
                        val descAndAlarm = getMetricDescAndAlarm(ctx, WTTId.X3VoiceCount, collectVO)
                        metricDesc = descAndAlarm.metricDesc
                        alarmString = descAndAlarm.alarmString
                    }
                    WTTId.X3VoiceFileCount.id -> {
                        val descAndAlarm = getMetricDescAndAlarm(ctx, WTTId.X3VoiceFileCount, collectVO)
                        metricDesc = descAndAlarm.metricDesc
                        alarmString = descAndAlarm.alarmString
                    }
                    else -> {
                        return
                    }
                }
            }

            logger.info("====WTTMetricAggregateFunction33========metricDesc:$metricDesc========alarmString:$alarmString===========")
            if(metricDesc.isEmpty() || alarmString.isEmpty()){
                return
            }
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

    private fun getMetricDescAndAlarm(ctx: Context, wttId: WTTId, collectVO: WTTCollectorVo): MetricDescAndAlarm {
        val key = getKeyString(ctx.currentKey)
        logger.info("====WTTMetricAggregateFunction33========key:$key=======")
        val firstDate = firstDataTime.get(key)
        logger.info("====WTTMetricAggregateFunction33========firstDate:$firstDate=======")
        val value0: Double
        val value1: Double
        val value2: Double
        val value3: Double
        val days = RowUtil.differentDays(collectVO.beginTime, Date())
        val differentDays = RowUtil.differentDays(Date(), firstDate)
        if (differentDays == days && differentDays == 0) {
            state.put(key, state.get(key) + collectVO.metricValue)
            logger.info("====WTTMetricAggregateFunction33========00  22state.get($key):${state.get(key)}=====collectVO.metricValue:${collectVO.metricValue}===")
            value1 = state1.get(key)
            value2 = state2.get(key)
            value3 = state3.get(key)
            value0 = state.get(key)
            logger.info("====WTTMetricAggregateFunction33=============================value0:$value0===")
        } else {
            value1 = state1.get(key)
            value2 = state2.get(key)
            value3 = state3.get(key)
            value0 = state.get(key)
        }

        logger.info("====WTTMetricAggregateFunction222========value2220:$value0=======")
        logger.info("====WTTMetricAggregateFunction222========value2221:$value1=======")
        logger.info("====WTTMetricAggregateFunction222========value2222:$value2=======")
        logger.info("====WTTMetricAggregateFunction222========value2223:$value3=======")
        val avg = (value1 + value2 + value3) / 3
        val abs = abs(value0 - avg)
        logger.info("====WTTMetricAggregateFunction222========avg:$avg=======")
        logger.info("====WTTMetricAggregateFunction222========abs:$abs=======")
        var metricDesc = ""
        var alarmString = ""
        val count = dayCount.get(key)
        logger.info("====WTTMetricAggregateFunction222========count:$count=======")
        if (count%4 == 0) {
            if (avg != 0.0) {
                if (abs / avg > 0.50) {
                    metricDesc = wttId.desc
                    alarmString = AlarmLevel.CriticalAlarm.desc
                }
            } else {
                if (abs > 0.0) {
                    metricDesc = wttId.desc
                    alarmString = AlarmLevel.CriticalAlarm.desc
                }
            }
        }

        return MetricDescAndAlarm(metricDesc, alarmString)
    }

    data class MetricDescAndAlarm(
        val metricDesc: String,
        val alarmString: String
    )

    private fun getKeyString(currentKey: Tuple): String {
        val missionID = currentKey.getField<String>(0)
        val metricId = currentKey.getField<String>(1)
        val neName = currentKey.getField<String>(2)
        val timeNo = currentKey.getField<String>(3)
        return """${missionID}_${metricId}_${neName}_$timeNo"""
    }

    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        val key = getKeyString(ctx.currentKey)
        logger.info("====onTimer========timestamp:$timestamp=======")
        logger.info("====onTimer========key:$key=======")
        val firstDate = firstDataTime.get(key)
        if(firstDate != null){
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

    }
}

