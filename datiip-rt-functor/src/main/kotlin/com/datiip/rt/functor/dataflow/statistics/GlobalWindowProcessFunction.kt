/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics

import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.windows.GlobalWindow
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.function.BiConsumer

/**
 * created by Xiao Zeng on 2020/9/8
 */
class GlobalWindowProcessFunction(
    private val modelID: String,
    private val windowSize: Long,
    private val functionList: List<BiConsumer<MutableIterable<Row>, Row>>,
    private val outSize: Int
) : ProcessWindowFunction<Row, Row, Tuple, GlobalWindow>() {

    private val logger = LoggerFactory.getLogger(ProcessWindowFunction::class.java)

    override fun process(key: Tuple, ctx: Context, iterator: MutableIterable<Row>, out: Collector<Row>) {
        logger.info("process rules...")
        val resultData = Row(outSize)
        val end = ctx.currentProcessingTime()
        val start = end - windowSize
        resultData.setField(0, start.toString())
        resultData.setField(1, end.toString())
        val missionID = key.getField<String>(0)
        for (i in 1 until key.arity) {
            resultData.setField(i + 1, key.getField(i))
        }
        functionList.forEach {
            it.accept(iterator, resultData)
        }
        val list = iterator.toList()
        val newRecall = list[0].getField(6) as String
        val result = Row(7)
        result.setField(0, "")
        result.setField(1, modelID)
        result.setField(2, missionID)
        result.setField(3, "")
        result.setField(4, "statistics")
        result.setField(5, resultData)
        result.setField(6, newRecall)
        out.collect(result)
    }
}
