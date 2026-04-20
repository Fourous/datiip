package com.datiip.rt.functor.dataflow.voice.correlation

import com.datiip.rt.functor.dataflow.pickingmetric.TimeStr2Format
import com.datiip.rt.functor.dataflow.statistics.TimestampStrategy
import org.apache.flink.streaming.api.TimeCharacteristic
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks
import org.apache.flink.streaming.api.operators.InternalTimerServiceImpl
import org.apache.flink.streaming.api.watermark.Watermark
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import kotlin.math.max

/**
 * @ClassName VoiceEventTime
 * @Description
 * @Author huyukang
 * @Date 2022/3/7  10:33
 **/

class VoiceEventTime(private val timeColumn: Int, private val maxOutOfOrderness: Long) : TimestampStrategy {


    override fun assignTimestampsAndWatermarks(dataStream: DataStream<Row>): SingleOutputStreamOperator<Row> {
        val timeColumnIndex = timeColumn
        val maxOutOfOrderness = maxOutOfOrderness //没有这条会报没有序列化异常
        val logger = LoggerFactory.getLogger(VoiceEventTime::class.java)
        dataStream.executionEnvironment.streamTimeCharacteristic = TimeCharacteristic.EventTime
        return dataStream.assignTimestampsAndWatermarks(object : AssignerWithPeriodicWatermarks<Row> {
            var curWatermark: Long = 1L
            override fun extractTimestamp(value: Row, timestamp: Long): Long {
                val eventTimeStr = value.getField(timeColumnIndex) as String
                logger.info("====eventTimeStr=$eventTimeStr====")
                val timeStr = eventTimeStr.substring(3, 17)
                val eventTime = TimeStr2Format.timeMillisFromTimeStr(timeStr)
                //logger.info("====lastWatermark=${curWatermark - 1L}=======")
                curWatermark = max(eventTime, curWatermark)
                logger.info("====curWatermark=${curWatermark - maxOutOfOrderness}=======")
                return eventTime
            }

            override fun getCurrentWatermark(): Watermark {
                return Watermark(curWatermark - maxOutOfOrderness)
            }
        })
    }
}
