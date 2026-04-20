package com.datiip.rt.functor.dataflow.extract.row

import org.apache.flink.types.Row
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/15
 */
object SameValueStrategyFactory {

    fun getStrategy(
        sameValueTypeEnum: SameValueTypeEnum,
        sortIndex: Int
    ): Function<Map<String, List<Row>>, List<Row>> {
        return when (sameValueTypeEnum) {
            SameValueTypeEnum.DISTINCT -> DistinctStrategy(sortIndex)
            SameValueTypeEnum.ALL -> AllStrategy(sortIndex)
            SameValueTypeEnum.GROUP -> GroupStrategy(sortIndex)
        }
    }

}
