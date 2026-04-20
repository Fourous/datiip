/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.rule

import com.datiip.rt.common.row.RowUtil
import org.apache.flink.types.Row
import java.io.Serializable

/**
 * 数据中包含的数字个数大于...
 *
 * created by YuKang Hu on 2020/9/1
 */
class HasNumCountGreaterThan(columns: List<String>, incolumns: List<Int>, properties: Map<String, Any>) : RuleFunctor, Serializable {

    val inIndex: Int = incolumns[0]
    val value: Int = properties["value"] as Int
    val field: String = columns[inIndex]
    override fun invoke(row: Row): Boolean {
        val resultRow = row.getField(5) as Row
        val recallColumn = row.getField(6) as String
        val tsData = RowUtil.fromRecallColumnData(recallColumn)
        val str = resultRow.getField(inIndex) as String?
        if (str.isNullOrBlank()) return false
        var count = 0
        for (char in str.toCharArray()) {
            if (Character.isDigit(char)) {
                count += 1
            }
        }
        return if(count > value){
            if (tsData.ruleId.isBlank()) {
                tsData.ruleId = "functor--HasNumCountGreaterThan_field--$field:$str has digit count greater than $value"
            } else {
                tsData.ruleId = tsData.ruleId + ";" + "functor--HasNumCountGreaterThan_field--$field:$str has digit count greater than $value"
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
