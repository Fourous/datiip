package com.datiip.rt.functor.dataflow.voice.correlation

import org.apache.flink.annotation.PublicEvolving
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.streaming.api.windowing.triggers.Trigger
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.slf4j.Logger
import org.slf4j.LoggerFactory

/**
 * @ClassName VoiceSplitEventTimeTrigger
 * @Description
 * @Author huyukang
 * @Date 2022/3/8  14:20
 **/

@PublicEvolving
class VoiceSplitEventTimeTrigger private constructor(private val maxOutOfOrderness: Long) : Trigger<Any, TimeWindow>() {
    val logger: Logger = LoggerFactory.getLogger(VoiceSplitEventTimeTrigger::class.java)
    @Throws(Exception::class)
    override fun onElement(element: Any, timestamp: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        //timestamp为实际数据中的事件时间
        logger.info("==data into!!!!!!!=")
        logger.info("==windowTimeAndCurrentWatermark:=${window.start}==${window.end}=====${ctx.currentProcessingTime}")
        logger.info("===windowMaxTimestamp:${window.maxTimestamp()}==timestamp:$timestamp===currentWatermark:${ctx
            .currentWatermark}")
        timeState = ctx.getPartitionedState(timeStateDesc)
        var timeValue = timeState.value()

        val watermarkState = ctx.getPartitionedState(watermarkState)
        val lastWatermark = watermarkState.value()

        if (lastWatermark == null) {
            val nowWatermark = timestamp - maxOutOfOrderness
            watermarkState.update(nowWatermark)
        }
        if (timestamp - maxOutOfOrderness > watermarkState.value()) {
            watermarkState.update(timestamp - maxOutOfOrderness)
        }
        logger.info("===curWatermark:${watermarkState.value()}")
        logger.info("===timeState.value()111:${timeState.value()}")
        return if (window.maxTimestamp() <= watermarkState.value()) {
            logger.info("onElement data触发............")
            if (timeState.value() != null) {
                ctx.deleteProcessingTimeTimer(timeState.value())
            }
            timeState.clear()
            TriggerResult.FIRE
        } else {
            ctx.registerEventTimeTimer(window.maxTimestamp())
            if (null == timeValue) {
                timeValue = ctx.currentProcessingTime + (window.end - window.start) + maxOutOfOrderness
                timeState.update(timeValue)
                ctx.registerProcessingTimeTimer(timeValue)
            }

            logger.info("===timeState.value()222222:${timeState.value()}")

            TriggerResult.CONTINUE
        }
    }

    //time为当前数据的事件时间,触发时调用
    override fun onEventTime(time: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        logger.info("onEventTime data触发............")
        logger.info("==onEventTime=windowMaxTimestamp:${window.maxTimestamp()}===time:$time====${ctx.currentWatermark}==")
        return if (time >= window.maxTimestamp()) TriggerResult.FIRE else TriggerResult.CONTINUE
    }

    //time为当前处理时间,根据注册的处理时间定时器触发
    override fun onProcessingTime(time: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        val timeState = ctx.getPartitionedState(timeStateDesc)
        val maxWindowTimeAndMaxOutOfOrderness = timeState.value()
        logger.info("==onProcessingTime=windowMaxTimestamp:${window.maxTimestamp()}===time:$time====$maxWindowTimeAndMaxOutOfOrderness==")
        if (maxWindowTimeAndMaxOutOfOrderness != null && time == maxWindowTimeAndMaxOutOfOrderness) {
            logger.info("onProcessingTime data触发............")
            ctx.deleteProcessingTimeTimer(timeState.value())
            timeState.clear()
            TriggerResult.FIRE_AND_PURGE
        }
        return TriggerResult.CONTINUE
    }

    @Throws(Exception::class)
    override fun clear(window: TimeWindow, ctx: TriggerContext) {
        logger.info("clear.........")
        ctx.deleteEventTimeTimer(window.maxTimestamp())
        val timeState = ctx.getPartitionedState(timeStateDesc)
        val maxWindowTimeAndMaxOutOfOrderness = timeState.value()
        if (maxWindowTimeAndMaxOutOfOrderness != null && ctx.currentProcessingTime >= maxWindowTimeAndMaxOutOfOrderness) {
            ctx.deleteProcessingTimeTimer(maxWindowTimeAndMaxOutOfOrderness)
        }
        timeState.clear()

    }

    override fun canMerge(): Boolean {
        return true
    }

    override fun onMerge(window: TimeWindow, ctx: OnMergeContext) {
        val windowMaxTimestamp = window.maxTimestamp()
        if (windowMaxTimestamp > ctx.currentWatermark) {
            ctx.registerEventTimeTimer(windowMaxTimestamp)
            val timeState = ctx.getPartitionedState(timeStateDesc)
            ctx.registerProcessingTimeTimer(timeState.value())
        }
    }

    override fun toString(): String {
        return "VoiceSplitEventTimeTrigger()"
    }

    companion object {
        private const val serialVersionUID = 1L
        lateinit var timeState: ValueState<Long>
        val timeStateDesc = ValueStateDescriptor("lastTimestamp", Long::class.java)
        val watermarkState = ValueStateDescriptor("lastWatermark", Long::class.java)
        fun create(maxOutOfOrderness: Long): VoiceSplitEventTimeTrigger {
            return VoiceSplitEventTimeTrigger(maxOutOfOrderness)
        }
    }

    /**
     * FIRE_AND_PURGE:将数据计算，输出结果，然后移除窗口,清空窗口中的数据
     * CONTINUE:窗口不作任何处理
     * FIRE:对数据计算，但不会清除，数据保存在内存中
     * PURGE:清除窗口及清除窗口中的数据
     *
     */
}
