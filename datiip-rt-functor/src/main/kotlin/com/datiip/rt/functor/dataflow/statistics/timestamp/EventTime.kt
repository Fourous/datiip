/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics.timestamp

import com.datiip.rt.functor.dataflow.statistics.TimestampStrategy
import org.apache.flink.streaming.api.TimeCharacteristic
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks
import org.apache.flink.streaming.api.watermark.Watermark
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import java.text.SimpleDateFormat
import java.util.*
import kotlin.math.max

/**
 * created by Xiao Zeng on 2020/9/3
 */
class EventTime(private val timeColumn: Int) : TimestampStrategy {


    override fun assignTimestampsAndWatermarks(dataStream: DataStream<Row>): SingleOutputStreamOperator<Row> {
        val timeColumnIndex = timeColumn
        //val logger = LoggerFactory.getLogger(EventTime::class.java)
        dataStream.executionEnvironment.streamTimeCharacteristic = TimeCharacteristic.EventTime
        return dataStream.assignTimestampsAndWatermarks(object : AssignerWithPeriodicWatermarks<Row> {
            var curWatermark: Long = 1L
            //val maxOutOfOrderness = 15 * 60 * 1000L + 1L //延时时长 15min
            override fun extractTimestamp(value: Row, timestamp: Long): Long {
                val eventTimeStr = value.getField(timeColumnIndex) as String
                //logger.info("====eventTimeStr=$eventTimeStr====")
                var eventTime = 0L
                if (eventTimeStr.length == 13) {
                    eventTime = eventTimeStr.toLong()
                }
                if (eventTimeStr.length == 19) {
                    eventTime = Date.parse(eventTimeStr.replace("-", "/"))
                }
                //logger.info("====lastWatermark=${curWatermark - 1L}=======")
                curWatermark = max(eventTime, curWatermark)
                //logger.info("====curWatermark=${curWatermark - 1L}=======")
                return eventTime
            }

            override fun getCurrentWatermark(): Watermark {
                return Watermark(curWatermark - 1L)
            }
        }).setParallelism(1)
    }
}
