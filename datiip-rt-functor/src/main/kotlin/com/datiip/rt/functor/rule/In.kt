/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.rule

import com.datiip.rt.common.row.RowUtil
import org.apache.flink.types.Row
import java.io.Serializable

/**
 * 数据包含于...之中
 *
 * Created by YouWei Zhang on 2020/4/5.
 */
class In(columns: List<String>, incolumns: List<Int>, properties: Map<String, Any>) : RuleFunctor, Serializable {

    val inIndex: Int = incolumns[0]
    val value: List<String> = (properties["value"] as String).split(",")
    val field: String = columns[inIndex]
    override fun invoke(row: Row): Boolean {
        val resultRow = row.getField(5) as Row
        val recallColumn = row.getField(6) as String
        val tsData = RowUtil.fromRecallColumnData(recallColumn)
        val str = resultRow.getField(inIndex) as String?
        if (str.isNullOrBlank()) return false
        return if(value.contains(str)){
            if (tsData.ruleId.isBlank()) {
                tsData.ruleId = "functor--In_field--$field:$str in $value"
            } else {
                tsData.ruleId = tsData.ruleId + ";" + "functor--In_field--$field:$str in $value"
            }

            val split = recallColumn.split("###")
            val list = split.toMutableList()
            list.removeAt(list.size - 1)
            list.add(tsData.toString())
            val newRecallValue = list.joinToString("###")
            row.setField(6, newRecallValue)
            true
        }else{
            false
        }
    }
}
