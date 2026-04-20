/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics.window

import com.fasterxml.jackson.databind.JsonNode
import org.apache.flink.streaming.api.TimeCharacteristic
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.types.Row
import java.util.concurrent.TimeUnit
import java.util.function.BiConsumer
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/8
 */
object WindowFactory {
    fun getWindow(
        windowTypeEnum: WindowTypeEnum,
        modelID: String,
        windowSize: Long,
        functionList: List<BiConsumer<MutableIterable<Row>, Row>>,
        properties: JsonNode,
        timeUnit: TimeUnit,
        timeCharacteristic: TimeCharacteristic,
        outSize: Int
    ): Function<DataStream<Row>, SingleOutputStreamOperator<Row>> {
        return when (windowTypeEnum) {
            WindowTypeEnum.SLIDING -> SlidingWindow(modelID, windowSize, functionList, properties, timeUnit, outSize)
            WindowTypeEnum.TUMBLING -> TumblingWindow(modelID, windowSize, functionList, properties, timeCharacteristic, outSize)
            WindowTypeEnum.SESSION -> SessionWindow(modelID, windowSize, functionList, properties, timeCharacteristic, outSize)
            WindowTypeEnum.GLOBAL -> GlobalWindow(modelID, windowSize, functionList, properties, timeCharacteristic, outSize)
        }
    }
}
