package com.datiip.rt.functor.dataflow.esmetric.wttfrontjk

import org.apache.flink.streaming.api.windowing.triggers.Trigger
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.slf4j.LoggerFactory

/**
 * @ClassName WTTEventTimeTrigger
 * @Description
 * @Author huyukang
 * @Date 2021/8/10  9:45
 **/
class WTTEventTimeTrigger : Trigger<WTTCollectorVo,TimeWindow>() {

    private val logger = LoggerFactory.getLogger(WTTEventTimeTrigger::class.java)

    override fun onEventTime(p0: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        return TriggerResult.CONTINUE
    }

    override fun clear(window: TimeWindow, p1: TriggerContext) {
        p1.deleteProcessingTimeTimer(window.maxTimestamp())
    }

    override fun onElement(p0: WTTCollectorVo, timestamp: Long, window: TimeWindow, ctx: TriggerContext): TriggerResult {
        logger.info("==========你妈数据进来了吧!!!!!!!!=====")
        logger.info("======window.maxTimestamp():${window.maxTimestamp()}=========")
        logger.info("======timestamp:${timestamp}=========")
        logger.info("======window.end():${window.end}=========")
        ctx.registerProcessingTimeTimer(window.maxTimestamp())
        return TriggerResult.CONTINUE
    }

    override fun onProcessingTime(p0: Long, p1: TimeWindow, ctx: TriggerContext): TriggerResult {
        logger.info("==========狗东西,触发计算!!!=====")
        logger.info("======p0:${p0}=========")
        return TriggerResult.FIRE
    }
}
