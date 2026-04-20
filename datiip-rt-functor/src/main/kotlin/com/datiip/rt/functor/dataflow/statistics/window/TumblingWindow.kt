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
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import java.util.function.BiConsumer
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/8
 */
class TumblingWindow(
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
            TimeCharacteristic.EventTime -> CustomWindowAssigner.of(Time.milliseconds(windowSize))
            TimeCharacteristic.IngestionTime -> TumblingProcessingTimeWindows.of(Time.milliseconds(windowSize))
            TimeCharacteristic.ProcessingTime -> TumblingProcessingTimeWindows.of(Time.milliseconds(windowSize))
        }
        return if (dataStream is KeyedStream<*, *>) {
            val keyedStream = dataStream as KeyedStream<Row, Tuple>
            if(keyedStream.executionEnvironment.streamTimeCharacteristic == TimeCharacteristic.EventTime){
                keyedStream.window(windowAssigner).trigger(CustomEventTimeTrigger.create()).process(TimeWindowProcessFunction(modelID, functionList, outSize)).name("KeyedTumblingWindow")
            }else{
                keyedStream.timeWindow(Time.milliseconds(windowSize)).process(TimeWindowProcessFunction(modelID, functionList, outSize)).name("KeyedTumblingWindow")
            }
        } else {
            if(dataStream.executionEnvironment.streamTimeCharacteristic == TimeCharacteristic.EventTime){
                dataStream.windowAll(windowAssigner).trigger(CustomEventTimeTrigger.create()).process(AllTimeWindowProcessFunction(modelID, functionList)).name("TumblingWindow")
            }else{
                dataStream.timeWindowAll(Time.milliseconds(windowSize)).process(AllTimeWindowProcessFunction(modelID, functionList)).name("TumblingWindow")
            }

        }
    }
}
