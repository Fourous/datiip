/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics

import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.text.SimpleDateFormat
import java.util.*
import java.util.function.BiConsumer

/**
 * created by Xiao Zeng on 2020/9/8
 */
class TimeWindowProcessFunction(
    private val modelID: String,
    private val functionList: List<BiConsumer<MutableIterable<Row>, Row>>,
    private val outSize: Int
) : ProcessWindowFunction<Row, Row, Tuple, TimeWindow>() {

    private val logger = LoggerFactory.getLogger(ProcessWindowFunction::class.java)

    override fun process(key: Tuple, ctx: Context, iterator: MutableIterable<Row>, out: Collector<Row>) {
        logger.info("process rules...")
        val resultData = Row(outSize)
        /*logger.info("====Long.MIN_VALUE= ${Long.MIN_VALUE}=======")
        logger.info("======currentWatermark== ${ctx.currentWatermark()}===currentProcessingTime=${ctx.currentProcessingTime()}======")*/
        val start = ctx.window().start
        val end = ctx.window().end
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        val startDate = Date(start)
        val endDate = Date(end)
        resultData.setField(0, dateFormat.format(startDate))
        resultData.setField(1, dateFormat.format(endDate))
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
