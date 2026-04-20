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
import kotlin.math.max

/**
 * created by Xiao Zeng on 2020/9/3
 */
class ProcessingTime : TimestampStrategy {

    override fun assignTimestampsAndWatermarks(dataStream: DataStream<Row>): SingleOutputStreamOperator<Row> {
        return dataStream.assignTimestampsAndWatermarks(object : AssignerWithPeriodicWatermarks<Row> {

            private var curWatermark = Long.MIN_VALUE

            override fun extractTimestamp(value: Row, timestamp: Long): Long {
                val currentTimeMillis = System.currentTimeMillis()
                val now = max(currentTimeMillis, this.curWatermark)
                this.curWatermark = now
                return currentTimeMillis
            }

            override fun getCurrentWatermark(): Watermark {
                val currentTimeMillis = System.currentTimeMillis()
                val now = max(currentTimeMillis, this.curWatermark)
                this.curWatermark = now
                return Watermark(curWatermark - 1L)
            }
        })
    }
}
