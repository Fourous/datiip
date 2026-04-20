/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics.timestamp

import com.datiip.rt.functor.dataflow.statistics.TimestampStrategy
import org.apache.flink.streaming.api.TimeCharacteristic
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.functions.IngestionTimeExtractor
import org.apache.flink.types.Row

/**
 * created by Xiao Zeng on 2020/9/3
 */
class IngestionTime : TimestampStrategy {

    override fun assignTimestampsAndWatermarks(dataStream: DataStream<Row>): SingleOutputStreamOperator<Row> {
        return dataStream.assignTimestampsAndWatermarks(IngestionTimeExtractor())
    }
}
