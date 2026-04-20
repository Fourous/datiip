package com.datiip.rt.functor.dataflow.voice.correlation

import com.datiip.rt.functor.dataflow.pickingmetric.TimeStr2Format
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks
import org.apache.flink.streaming.api.watermark.Watermark
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import kotlin.math.max

/**
 * @ClassName VoiceEventTime2
 * @Description
 * @Author huyukang
 * @Date 2022/3/10  16:38
 **/

class VoiceEventTime2(private val timeColumn: Int, private val maxOutOfOrderness: Long) : AssignerWithPeriodicWatermarks<Row> {

    val logger = LoggerFactory.getLogger(VoiceEventTime2::class.java)
    var curWatermark: Long = 1L

    override fun extractTimestamp(value: Row, timestamp: Long): Long {
        val eventTimeStr = value.getField(timeColumn) as String
        logger.info("====eventTimeStr=$eventTimeStr====")
        val timeStr = eventTimeStr.substring(3, 17)
        val eventTime = TimeStr2Format.timeMillisFromTimeStr(timeStr)
        curWatermark = max(eventTime, curWatermark)
        logger.info("===extractTimestamp=curWatermark=${curWatermark - maxOutOfOrderness}=======")
        return eventTime
    }

    override fun getCurrentWatermark(): Watermark {
        logger.info("===getCurrentWatermark=curWatermark=${curWatermark - maxOutOfOrderness}=======")
        return Watermark(curWatermark - maxOutOfOrderness - 1L)
    }
}
