package com.datiip.rt.functor.dataflow.substring

import org.apache.flink.types.Row
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/11
 */
object SubstringFactory {

    fun getSubstringStrategy(
        substringTypeEnum: SubstringTypeEnum,
        columnIndex: Int,
        propertiesEntity: SubstringProperties
    ): Function<Row, Row> {
        return when (substringTypeEnum) {
            SubstringTypeEnum.POSITION -> PositionSubstring(columnIndex, propertiesEntity.keepOrigin, propertiesEntity.start!!, propertiesEntity.end!!)
            SubstringTypeEnum.STRING -> CharSequenceSubstring(columnIndex, propertiesEntity.keepOrigin, propertiesEntity.substringRule, propertiesEntity.targetString!!)
            SubstringTypeEnum.DATE -> DateSubstring(columnIndex, propertiesEntity.keepOrigin, propertiesEntity.year, propertiesEntity.month, propertiesEntity.day, propertiesEntity.hour, propertiesEntity.minute, propertiesEntity.second)
        }
    }

}
