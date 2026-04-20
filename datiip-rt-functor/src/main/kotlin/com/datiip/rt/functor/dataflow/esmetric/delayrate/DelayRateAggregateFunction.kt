package com.datiip.rt.functor.dataflow.esmetric.delayrate

import com.datiip.rt.functor.dataflow.pickingmetric.TimeStr2Format
import org.apache.flink.api.common.state.MapState
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.api.common.typeinfo.TypeHint
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.api.java.typeutils.MapTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.text.NumberFormat

/**
 * @ClassName DelayRateAggregateFunction
 * @Description
 * @Author huyukang
 * @Date 2021/11/15  17:20
 **/

class DelayRateAggregateFunction : KeyedProcessFunction<Tuple, DelayRateCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(DelayRateAggregateFunction::class.java)

    @Transient
    private lateinit var lastCount: MapState<Long, MutableMap<String, Int>>

    @Transient
    private lateinit var lastTotalCount: MapState<Long, Int>

    @Transient
    private lateinit var lastTimeState: ValueState<Long>

    override fun open(parameters: Configuration) {
        val lastStateDescriptor: MapStateDescriptor<Long, MutableMap<String, Int>> = MapStateDescriptor("lastCount", TypeInformation.of(Long::class.java), MapTypeInfo.of(object : TypeHint<MutableMap<String, Int>>() {}))
        val lastTotalStateDescriptor: MapStateDescriptor<Long, Int> = MapStateDescriptor("lastTotalCount", TypeInformation.of(Long::class.java), TypeInformation.of(Int::class.java))
        val lastTimeStateDescriptor: ValueStateDescriptor<Long> = ValueStateDescriptor("lastTimestamp", Long::class.java)

        lastCount = runtimeContext.getMapState(lastStateDescriptor)
        lastTotalCount = runtimeContext.getMapState(lastTotalStateDescriptor)
        lastTimeState = runtimeContext.getState(lastTimeStateDescriptor)
    }


    override fun processElement(delayRateCollectorVo: DelayRateCollectorVo, ctx: Context, out: Collector<Row>) {

        val delayRateCondition = delayRateCollectorVo.delayRateCondition!!
        val delayMetricIds = delayRateCondition.delayMetricIds

        val currentKey = ctx.currentKey
        val timeDimention = currentKey.getField<String>(4)
        val dimentionTime = timeDimention.toLong() * 60 * 1000L

        val keyStr = "${delayRateCollectorVo.metricId}|++|${delayRateCollectorVo.dataSource}"

        if(delayRateCollectorVo.beginTime.isBlank() || delayRateCollectorVo.busiBeginTime.isBlank()){
            return
        }
        val beginTimeStamp = TimeStr2Format.getTimeStamp(delayRateCollectorVo.beginTime)
        val busiBeginTimeStamp = TimeStr2Format.getTimeStamp(delayRateCollectorVo.busiBeginTime)

        logger.info("busiBeginTimeStamp=================:$busiBeginTimeStamp")
        logger.info("beginTimeStamp - busiBeginTimeStamp=================:${beginTimeStamp - busiBeginTimeStamp}")
        logger.info("System.currentTimeMillis()=================:${System.currentTimeMillis()}")
        logger.info("dimentionTime=================:$dimentionTime")
        logger.info("beginTimeStamp - busiBeginTimeStamp >= dimentionTime=================:${beginTimeStamp - busiBeginTimeStamp >= dimentionTime}")

        val currentTimeStr = TimeStr2Format.getCurrentTimeStr()
        val transTimeByTimeDimentionEnd = TimeStr2Format.transTimeByTimeDimentionEnd(currentTimeStr, timeDimention)
        val timeStamp = TimeStr2Format.getTimeStamp(transTimeByTimeDimentionEnd)
        logger.info("currentTimeStr=================:$currentTimeStr")
        logger.info("transTimeByTimeDimentionEnd=================:$transTimeByTimeDimentionEnd")
        logger.info("transTimeByTimeDimentionEnd timeStamp=================:$timeStamp")
        val lastStateTime = lastTimeState.value() ?: Long.MAX_VALUE
        if (lastStateTime == Long.MAX_VALUE) {
            lastTimeState.update(timeStamp)
            ctx.timerService().registerProcessingTimeTimer(timeStamp)
        }

        if (lastStateTime != Long.MAX_VALUE && timeStamp != lastStateTime) {
            lastTimeState.update(timeStamp)
            lastCount.put(timeStamp, emptyMap<String, Int>().toMutableMap())
            lastTotalCount.put(timeStamp, 0)
        }
        val totalCountState = lastTotalCount.get(timeStamp)
        logger.info("totalCountState==================:$totalCountState")
        if (null == totalCountState || totalCountState == 0) {
            lastTotalCount.put(timeStamp, 1)
        } else {
            lastTotalCount.put(timeStamp, totalCountState + 1)
        }


        val countState = lastCount.get(timeStamp)
        logger.info("countState==================:$countState")
        if (delayMetricIds.contains(delayRateCollectorVo.metricId)) {
            if (beginTimeStamp - busiBeginTimeStamp >= dimentionTime) {
                when {
                    countState.isNullOrEmpty() -> {
                        val newMap = mutableMapOf<String, Int>()
                        newMap[keyStr] = 1
                        lastCount.put(timeStamp, newMap)
                    }
                    else -> {
                        if (countState.contains(keyStr)) {
                            val lastInt = countState[keyStr]!!
                            countState[keyStr] = lastInt + 1
                        } else {
                            countState[keyStr] = 1
                        }
                        lastCount.put(timeStamp, countState)
                    }
                }
            } else {
                when {
                    countState.isNullOrEmpty() -> {
                        val newMap = mutableMapOf<String, Int>()
                        newMap[keyStr] = 0
                        lastCount.put(timeStamp, newMap)
                    }
                    else -> {
                        if (countState.contains(keyStr)) {
                            val lastInt = countState[keyStr]!!
                            countState[keyStr] = lastInt
                        } else {
                            countState[keyStr] = 0
                        }
                        lastCount.put(timeStamp, countState)
                    }
                }
            }

        }


        /* if (totalCountState == Int.MAX_VALUE || countState == Int.MAX_VALUE) {
			 lastTotalCount.update(1)
			 if (beginTimeStamp - busiBeginTimeStamp >= dimentionTime) {
				 lastCount.update(1)
			 } else {
				 lastCount.update(0)
			 }
		 } else {
			 logger.info("==========else count!!!!!!!!!!!===========")
			 lastTotalCount.update(totalCountState + 1)
			 if (beginTimeStamp - busiBeginTimeStamp >= dimentionTime) {
				 lastCount.update(countState + 1)
			 } else {
				 lastCount.update(countState)
			 }
		 }*/

    }

    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        val currentKey = ctx.currentKey
        val tableName = currentKey.getField<String>(0)
        val modelID = currentKey.getField<String>(1)
        val missionID = currentKey.getField<String>(2)
        val recallDescribe = currentKey.getField<String>(3)
        val timeDimention = currentKey.getField<String>(4)
        val dimentionTime = timeDimention.toLong() * 60 * 1000L
        val lastTotal = lastTotalCount.get(timestamp)
        val count = lastCount.get(timestamp)
        lastCount.remove(timestamp)
        logger.info("onTimer lastTotal==================:$lastTotal")
        logger.info("onTimer count==================:$count")
        val currentTimeStr = TimeStr2Format.getCurrentTimeStr()
        val transTimeByTimeDimentionEnd = TimeStr2Format.transTimeByTimeDimentionEnd(currentTimeStr, timeDimention)
        val timeStamp = TimeStr2Format.getTimeStamp(transTimeByTimeDimentionEnd)
        logger.info("onTimer currentTimeStr=================:$currentTimeStr")
        logger.info("onTimer transTimeByTimeDimentionEnd=================:$transTimeByTimeDimentionEnd")
        logger.info("onTimer transTimeByTimeDimentionEnd timeStamp=================:$timeStamp")
        ctx.timerService().registerProcessingTimeTimer(timeStamp)
        val countBeginTime = TimeStr2Format.getTimeStr(timestamp - dimentionTime)
        val countEndTime = TimeStr2Format.getTimeStr(timestamp)

        if (null != lastTotal && lastTotal != 0) {
            val countIter = count.iterator()
            while (countIter.hasNext()) {
                val next = countIter.next()
                val value = next.value
                val countDouble = value.toDouble()
                val key = next.key
                val split = key.split("|++|")
                val metricId = split[0]
                val dataSource = split[1]

                val totalDouble = lastTotal.toDouble()
                val numberFormat = NumberFormat.getInstance()
                numberFormat.maximumFractionDigits = 2
                val delayRate = numberFormat.format(countDouble / totalDouble * 100) + "%"
                val row = Row(5)
                row.setField(0, metricId)
                row.setField(1, dataSource)
                row.setField(2, delayRate)
                row.setField(3, countBeginTime)
                row.setField(4, countEndTime)
                val result = Row(7)
                result.setField(0, tableName)
                result.setField(1, modelID)
                result.setField(2, missionID)
                result.setField(3, "")
                result.setField(4, "delayRateCalculation")
                result.setField(5, row)
                result.setField(6, recallDescribe)
                logger.info("onTimer result==================:$result")
                countIter.remove()
                out.collect(result)
            }
        }
    }


}
