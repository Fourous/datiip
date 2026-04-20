package com.datiip.rt.functor.dataflow.extract.row

import org.apache.flink.types.Row
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/15
 */
class GroupStrategy(
    val sortIndex: Int
) : Function<Map<String, List<Row>>, List<Row>> {

    override fun apply(t: Map<String, List<Row>>): List<Row> {
        val groupAndSort = mutableListOf<Row>()
        t.forEach { (_, value) ->
            // 先根据排序列进行分组，根据key对组进行升序排序
            value.groupBy { it.getField(sortIndex) as String }.toSortedMap().forEach {
                groupAndSort.addAll(it.value)
            }
        }
        return groupAndSort
    }
}
