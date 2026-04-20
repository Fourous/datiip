package com.datiip.rt.functor.dataflow.extract.row

import org.apache.flink.types.Row
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/15
 */
class AllStrategy(
    val sortIndex: Int
) : Function<Map<String, List<Row>>, List<Row>> {

    override fun apply(t: Map<String, List<Row>>): List<Row> {
        val all = mutableListOf<Row>()
        t.forEach { (_, value) ->
            all.addAll(value)
        }
        return all
    }
}
