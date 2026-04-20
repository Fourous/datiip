package com.datiip.rt.functor.dataflow.extract.row

import org.apache.flink.types.Row
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/15
 */
class DistinctStrategy(
    val sortIndex: Int
) : Function<Map<String, List<Row>>, List<Row>> {

    override fun apply(t: Map<String, List<Row>>): List<Row> {
        val distinct = mutableListOf<Row>()
        t.forEach { (_, value) ->
            distinct.addAll(value.distinctBy { it.getField(sortIndex) as String })
        }
        return distinct
    }
}
