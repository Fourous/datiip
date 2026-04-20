/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics

import org.apache.flink.types.Row
import java.io.Serializable
import java.util.function.BiConsumer
import kotlin.math.max
import kotlin.math.min

/**
 * created by Xiao Zeng on 2020/9/3
 */
class Range(private val statisticRule: StatisticRule) : BiConsumer<MutableIterable<Row>, Row>, Serializable {
    override fun accept(t: MutableIterable<Row>, u: Row) {
        val distinct = statisticRule.distinct
        val statisticFieldIndex = statisticRule.statisticFieldIndex
        val iterator = t.iterator()
        val values = mutableListOf<String>()
        var minValue = Long.MAX_VALUE
        var maxValue = Long.MIN_VALUE
        while (iterator.hasNext()) {
            val row = iterator.next()
            val value = row.getField(statisticFieldIndex) as String
            if (!distinct || !values.contains(value)) {
                maxValue = max(value.toLong(), maxValue)
                minValue = min(value.toLong(), minValue)
            }
        }
        u.setField(statisticRule.outColumnIndex, "$minValue-$maxValue")
    }
}
