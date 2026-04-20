package com.datiip.rt.functor.dataflow.voiceComparison

import org.apache.flink.streaming.api.windowing.triggers.Trigger
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory

/**
 * created by YuKang Hu on 2021/4/26
 */
class TimeAndCountTrigger : Trigger<Row, TimeWindow>() {
    private val logger = LoggerFactory.getLogger(TimeAndCountTrigger::class.java)

    companion object {
        var flagCount = 0
    }

    override fun onEventTime(time: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        return TriggerResult.CONTINUE
    }

    override fun clear(window: TimeWindow, ctx: TriggerContext) {
        ctx.deleteProcessingTimeTimer(window.maxTimestamp())
    }

    override fun onElement(row: Row, timestamp: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        ctx.registerProcessingTimeTimer(window.maxTimestamp())
        logger.info("trigger row:$row")
        logger.info("trigger rowCount:$flagCount")
        if (flagCount > 20000) {
            flagCount = 0
            return TriggerResult.FIRE
        } else {
            flagCount++
        }
        return TriggerResult.CONTINUE
    }

    override fun onProcessingTime(time: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        return TriggerResult.FIRE
    }
}
