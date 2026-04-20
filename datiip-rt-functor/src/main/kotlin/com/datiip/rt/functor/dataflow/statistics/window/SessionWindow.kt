/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics.window

import com.datiip.rt.functor.dataflow.statistics.AllTimeWindowProcessFunction
import com.datiip.rt.functor.dataflow.statistics.TimeWindowProcessFunction
import com.fasterxml.jackson.databind.JsonNode
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.streaming.api.TimeCharacteristic
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.KeyedStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows
import org.apache.flink.streaming.api.windowing.assigners.ProcessingTimeSessionWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.types.Row
import java.util.function.BiConsumer
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/8
 */
class SessionWindow(
    val modelID: String,
    val windowSize: Long,
    val functionList: List<BiConsumer<MutableIterable<Row>, Row>>,
    val properties: JsonNode,
    val timeCharacteristic: TimeCharacteristic,
    val outSize: Int
) : Function<DataStream<Row>, SingleOutputStreamOperator<Row>> {

    @Suppress("UNCHECKED_CAST")
    override fun apply(dataStream: DataStream<Row>): SingleOutputStreamOperator<Row> {
        val windowAssigner = when (timeCharacteristic) {
            TimeCharacteristic.EventTime -> EventTimeSessionWindows.withGap(Time.milliseconds(windowSize))
            TimeCharacteristic.IngestionTime -> ProcessingTimeSessionWindows.withGap(Time.milliseconds(windowSize))
            TimeCharacteristic.ProcessingTime -> ProcessingTimeSessionWindows.withGap(Time.milliseconds(windowSize))
        }
        return if (dataStream is KeyedStream<*, *>) {
            val keyedStream = dataStream as KeyedStream<Row, Tuple>
            keyedStream.window(windowAssigner).process(TimeWindowProcessFunction(modelID, functionList, outSize)).name("KeyedSessionWindow")
        } else {
            dataStream.windowAll(windowAssigner).process(AllTimeWindowProcessFunction(modelID, functionList)).name("SessionWindow")
        }
    }
}
