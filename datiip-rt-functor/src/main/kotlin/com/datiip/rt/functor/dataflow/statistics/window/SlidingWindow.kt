/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics.window

import com.datiip.rt.functor.dataflow.statistics.AllTimeWindowProcessFunction
import com.datiip.rt.functor.dataflow.statistics.TimeWindowProcessFunction
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.KeyedStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.types.Row
import java.util.concurrent.TimeUnit
import java.util.function.BiConsumer
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/8
 */
class SlidingWindow(
    val modelID: String,
    val windowSize: Long,
    val functionList: List<BiConsumer<MutableIterable<Row>, Row>>,
    val properties: JsonNode,
    val timeUnit: TimeUnit,
    val outSize: Int
) : Function<DataStream<Row>, SingleOutputStreamOperator<Row>> {

    @Suppress("UNCHECKED_CAST")
    override fun apply(dataStream: DataStream<Row>): SingleOutputStreamOperator<Row> {
        return if (dataStream is KeyedStream<*, *>) {
            val keyedStream = dataStream as KeyedStream<Row, Tuple>
            val windowSlideValue = (properties["windowSlide"] as TextNode).textValue().toLong()
            val windowSlide = timeUnit.toMillis(windowSlideValue)
            keyedStream.timeWindow(Time.milliseconds(windowSize), Time.milliseconds(windowSlide)).process(TimeWindowProcessFunction(modelID, functionList, outSize)).name("KeyedSlidingWindow")
        } else {
            val windowSlideValue = (properties["windowSlide"] as TextNode).textValue().toLong()
            val windowSlide = timeUnit.toMillis(windowSlideValue)
            dataStream.timeWindowAll(Time.milliseconds(windowSize), Time.milliseconds(windowSlide)).process(AllTimeWindowProcessFunction(modelID, functionList)).name("SlidingWindow")
        }
    }
}
