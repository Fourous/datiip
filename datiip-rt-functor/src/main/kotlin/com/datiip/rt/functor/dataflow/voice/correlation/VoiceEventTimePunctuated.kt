package com.datiip.rt.functor.dataflow.voice.correlation

import com.datiip.rt.functor.dataflow.pickingmetric.TimeStr2Format
import org.apache.flink.streaming.api.functions.AssignerWithPunctuatedWatermarks
import org.apache.flink.streaming.api.watermark.Watermark
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory

/**
 * @ClassName VoiceEventTimePunctuated
 * @Description
 * @Author huyukang
 * @Date 2022/3/14  15:19
 **/

class VoiceEventTimePunctuated(private val timeColumn: Int, private val maxOutOfOrderness: Long) : AssignerWithPunctuatedWatermarks<Row> {

    val logger = LoggerFactory.getLogger(VoiceEventTimePunctuated::class.java)
    override fun extractTimestamp(value: Row, previousElementTimestamp: Long): Long {
        val eventTimeStr = value.getField(timeColumn) as String
        logger.info("====eventTimeStr=$eventTimeStr====")
        val timeStr = eventTimeStr.substring(3, 17)
        return TimeStr2Format.timeMillisFromTimeStr(timeStr)
    }

    override fun checkAndGetNextWatermark(lastValue: Row, extractedTimestamp: Long): Watermark {
        logger.info("====curWatermark=${extractedTimestamp - maxOutOfOrderness}=======")
        return Watermark(extractedTimestamp - maxOutOfOrderness)
    }
}
