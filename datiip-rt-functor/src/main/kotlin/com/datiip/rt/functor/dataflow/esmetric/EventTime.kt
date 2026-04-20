package com.datiip.rt.functor.dataflow.esmetric

import com.datiip.rt.functor.dataflow.statistics.TimestampStrategy
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks
import org.apache.flink.streaming.api.watermark.Watermark
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import java.util.*
import kotlin.math.max

/**
 * @ClassName EventTime
 * @Description
 * @Author huyukang
 * @Date 2021/8/4  11:09
 **/

class EventTime(private val timeColumn: Int) : TimestampStrategy {
    override fun assignTimestampsAndWatermarks(dataStream: DataStream<Row>): SingleOutputStreamOperator<Row> {
        val timeColumnIndex = timeColumn
        val logger = LoggerFactory.getLogger(EventTime::class.java)
        return dataStream.assignTimestampsAndWatermarks(object : AssignerWithPeriodicWatermarks<Row> {

            private var curWatermark = Long.MIN_VALUE

            override fun extractTimestamp(value: Row, timestamp: Long): Long {
                logger.info("===EventTime===========value:$value========")
                logger.info("===EventTime===========timeColumnIndex:$timeColumnIndex========")
                val row = value.getField(5) as Row
                logger.info("===EventTime===========row:$row========")
                val eventTime = row.getField(timeColumnIndex) as String
                logger.info("==========eventTime:$eventTime========")
                val time = Date.parse(eventTime.replace("-", "/"))
                val now = max(time, this.curWatermark)
                this.curWatermark = now
                logger.info("==========extractTimestamp  curWatermark:${this.curWatermark}========")
                logger.info("==========time:$time========")
                return time
            }

            override fun getCurrentWatermark(): Watermark {
                val now = max(System.currentTimeMillis(), this.curWatermark)
                this.curWatermark = now
                logger.info("==========getCurrentWatermark:${this.curWatermark}========")
                return Watermark(curWatermark - 1L)
            }
        })
    }
}
