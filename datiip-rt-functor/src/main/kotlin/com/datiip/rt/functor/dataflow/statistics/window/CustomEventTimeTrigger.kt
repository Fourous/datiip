package com.datiip.rt.functor.dataflow.statistics.window

import org.apache.flink.annotation.PublicEvolving
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.streaming.api.windowing.triggers.Trigger
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.slf4j.LoggerFactory

/**
 * @ClassName CustomEventTimeTrigger
 * @Description
 * @Author huyukang
 * @Date 2021/9/15  15:11
 **/

@PublicEvolving
class CustomEventTimeTrigger private constructor() : Trigger<Any, TimeWindow>() {

    private val timeStateDesc = ValueStateDescriptor("lastTimestamp", Long::class.java)

    val logger = LoggerFactory.getLogger(CustomEventTimeTrigger::class.java)
    @Throws(Exception::class)
    override fun onElement(element: Any, timestamp: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        /*logger.info("================================shu ju jin lai le!!!!!!!!!!!===================================")
        logger.info("==need time:=${window.start}==${window.end}===${ctx.currentWatermark}==")
        logger.info("===111=window.maxTimestamp():${window.maxTimestamp()}======ctx.currentWatermark:${ctx.currentWatermark}======")*/
        //logger.info("==========delay:${delay}==")
        //logger.info("==========ctx.currentProcessingTime:${ctx.currentProcessingTime}==")
        val timeState = ctx.getPartitionedState(timeStateDesc)
        val timeValue = timeState.value() ?: ctx.currentProcessingTime + delay
        //logger.info("==========timeValue:${timeValue}==")
        timeState.update(timeValue)
        return if (window.maxTimestamp() <= ctx.currentWatermark) {
            ctx.deleteProcessingTimeTimer(timeState.value())
            timeState.clear()
            TriggerResult.FIRE
        } else {
            ctx.registerProcessingTimeTimer(timeState.value())
            ctx.registerEventTimeTimer(window.maxTimestamp())
            TriggerResult.CONTINUE
        }
    }

    override fun onEventTime(time: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        //logger.info("==onEventTime====time:$time=======window.maxTimestamp():${window.maxTimestamp()}==")
        return if (time >= window.maxTimestamp()) TriggerResult.FIRE else TriggerResult.CONTINUE
    }

    @Throws(Exception::class)
    override fun onProcessingTime(time: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        val timeState = ctx.getPartitionedState(timeStateDesc)
        //logger.info("==onProcessingTime====time:$time=======timeValue:${timeState.value()}==")
        return if (timeState.value() == time) {
            //logger.info("====2222222===delete ProcessingTimeTimer!===clear time state!==")
            ctx.deleteProcessingTimeTimer(timeState.value())
            timeState.clear()
            TriggerResult.FIRE_AND_PURGE
        } else {
            TriggerResult.CONTINUE
        }
    }

    @Throws(Exception::class)
    override fun clear(window: TimeWindow, ctx: TriggerContext) {
        ctx.deleteEventTimeTimer(window.maxTimestamp())
        val timeState = ctx.getPartitionedState(timeStateDesc)
        ctx.deleteProcessingTimeTimer(timeState.value())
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
        return "CustomEventTimeTrigger()"
    }

    companion object {
        private const val serialVersionUID = 1L
        private const val delay = 15 * 60 * 1000L
        fun create(): CustomEventTimeTrigger {
            return CustomEventTimeTrigger()
        }
    }
}
