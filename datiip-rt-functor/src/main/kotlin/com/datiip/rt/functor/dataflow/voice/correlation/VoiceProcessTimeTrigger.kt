package com.datiip.rt.functor.dataflow.voice.correlation

import org.apache.flink.annotation.PublicEvolving
import org.apache.flink.streaming.api.windowing.triggers.Trigger
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult
import org.apache.flink.streaming.api.windowing.windows.TimeWindow

/**
 * @ClassName VoiceProcessTimeTrigger
 * @Description
 * @Author huyukang
 * @Date 2022/3/15  17:15
 **/

@PublicEvolving
class VoiceProcessTimeTrigger private constructor(private val maxOutOfOrderness: Long) : Trigger<Any, TimeWindow>() {
    override fun onElement(element: Any, timestamp: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        ctx.registerProcessingTimeTimer(window.maxTimestamp() + maxOutOfOrderness)
        return TriggerResult.CONTINUE
    }

    @Throws(Exception::class)
    override fun onEventTime(time: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        return TriggerResult.CONTINUE
    }

    override fun onProcessingTime(time: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        return TriggerResult.FIRE
    }

    @Throws(Exception::class)
    override fun clear(window: TimeWindow, ctx: TriggerContext) {
        ctx.deleteProcessingTimeTimer(window.maxTimestamp() + maxOutOfOrderness)
    }

    override fun canMerge(): Boolean {
        return true
    }

    override fun onMerge(window: TimeWindow, ctx: OnMergeContext) {
        val windowMaxTimestamp = window.maxTimestamp() + maxOutOfOrderness
        if (windowMaxTimestamp > ctx.currentProcessingTime) {
            ctx.registerProcessingTimeTimer(windowMaxTimestamp)
        }
    }

    override fun toString(): String {
        return "ProcessingTimeTrigger()"
    }

    companion object {
        private const val serialVersionUID = 1L
        fun create(maxOutOfOrderness: Long): VoiceProcessTimeTrigger {
            return VoiceProcessTimeTrigger(maxOutOfOrderness)
        }
    }
}
