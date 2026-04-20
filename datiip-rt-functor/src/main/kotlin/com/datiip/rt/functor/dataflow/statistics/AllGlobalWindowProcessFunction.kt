/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics

import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction
import org.apache.flink.streaming.api.windowing.windows.GlobalWindow
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.function.BiConsumer

/**
 * created by Xiao Zeng on 2020/9/8
 */
class AllGlobalWindowProcessFunction(
    private val modelID: String,
    private val windowSize: Long,
    private val functionList: List<BiConsumer<MutableIterable<Row>, Row>>
) : ProcessAllWindowFunction<Row, Row, GlobalWindow>() {

    private val logger = LoggerFactory.getLogger(AllGlobalWindowProcessFunction::class.java)

    override fun process(ctx: Context, iterator: MutableIterable<Row>, out: Collector<Row>) {

        logger.info("process rules...")
        val resultData = Row(functionList.size + 2)
        val end = System.currentTimeMillis()
        val start = end - windowSize
        resultData.setField(0, start.toString())
        resultData.setField(1, end.toString())
        functionList.forEach {
            it.accept(iterator, resultData)
        }
        val list = iterator.toList()
        val newRecall = list[0].getField(6) as String
        val result = Row(7)
        result.setField(0, "")
        result.setField(1, modelID)
        result.setField(2, "")
        result.setField(3, "")
        result.setField(4, "statistics")
        result.setField(5, resultData)
        result.setField(6, newRecall)
        out.collect(result)
    }
}
