package com.datiip.rt.functor.dataflow.voice.correlation

import com.datiip.rt.functor.dataflow.statistics.TimestampStrategy
import org.apache.flink.streaming.api.TimeCharacteristic
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.functions.timestamps.AscendingTimestampExtractor
import org.apache.flink.types.Row

/**
 * @ClassName IntervalJoinEventTime
 * @Description
 * @Author huyukang
 * @Date 2021/12/28  11:19
 **/
class IntervalJoinEventTime(private val timeColumn: Int) : TimestampStrategy {
    override fun assignTimestampsAndWatermarks(dataStream: DataStream<Row>): SingleOutputStreamOperator<Row> {
        val timeColumnIndex = timeColumn
        dataStream.executionEnvironment.streamTimeCharacteristic = TimeCharacteristic.EventTime
        return dataStream.assignTimestampsAndWatermarks(object : AscendingTimestampExtractor<Row>() {

            override fun extractAscendingTimestamp(value: Row): Long {
                val timeStr = value.getField(timeColumnIndex) as String
                return timeStr.toLong()
            }
        }).setParallelism(1)
    }
}
