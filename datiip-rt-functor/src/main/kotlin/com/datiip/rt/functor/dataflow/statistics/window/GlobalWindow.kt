/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics.window

import com.datiip.rt.functor.dataflow.statistics.AllGlobalWindowProcessFunction
import com.datiip.rt.functor.dataflow.statistics.GlobalWindowProcessFunction
import com.fasterxml.jackson.databind.JsonNode
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.streaming.api.TimeCharacteristic
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.KeyedStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.windowing.assigners.GlobalWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.triggers.ContinuousEventTimeTrigger
import org.apache.flink.streaming.api.windowing.triggers.ContinuousProcessingTimeTrigger
import org.apache.flink.streaming.api.windowing.windows.GlobalWindow
import org.apache.flink.types.Row
import java.util.function.BiConsumer
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/8
 */
class GlobalWindow(
    val modelID: String,
    val windowSize: Long,
    val functionList: List<BiConsumer<MutableIterable<Row>, Row>>,
    val properties: JsonNode,
    val timeCharacteristic: TimeCharacteristic,
    val outSize: Int
) : Function<DataStream<Row>, SingleOutputStreamOperator<Row>> {

    @Suppress("UNCHECKED_CAST")
    override fun apply(dataStream: DataStream<Row>): SingleOutputStreamOperator<Row> {
        val trigger = when (timeCharacteristic) {
            TimeCharacteristic.EventTime -> ContinuousEventTimeTrigger.of<GlobalWindow>(Time.milliseconds(windowSize))
            TimeCharacteristic.IngestionTime -> ContinuousProcessingTimeTrigger.of<GlobalWindow>(Time.milliseconds(windowSize))
            TimeCharacteristic.ProcessingTime -> ContinuousProcessingTimeTrigger.of<GlobalWindow>(Time.milliseconds(windowSize))
        }
        return if (dataStream is KeyedStream<*, *>) {
            val keyedStream = dataStream as KeyedStream<Row, Tuple>
            keyedStream
                .window(GlobalWindows.create())
                .trigger(trigger)
                .process(GlobalWindowProcessFunction(modelID, windowSize, functionList, outSize)).name("KeyedGlobalWindow")
        } else {
            dataStream
                .windowAll(GlobalWindows.create())
                .trigger(trigger)
                .process(AllGlobalWindowProcessFunction(modelID, windowSize, functionList)).name("GlobalWindow")
        }
    }
}
