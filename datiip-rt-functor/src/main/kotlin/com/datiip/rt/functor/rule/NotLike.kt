/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.rule

import com.datiip.rt.common.row.RowUtil
import org.apache.flink.types.Row
import java.io.Serializable

/**
 * 数据not like...
 *
 * created by YuKang Hu on 2020/9/1
 */
class NotLike(columns: List<String>, incolumns: List<Int>, properties: Map<String, Any>) : RuleFunctor, Serializable {

    val inIndex: Int = incolumns[0]
    val value: String = properties["value"] as String
    val field: String = columns[inIndex]
    override fun invoke(row: Row): Boolean {
        val resultRow = row.getField(5) as Row
        val recallColumn = row.getField(6) as String
        val tsData = RowUtil.fromRecallColumnData(recallColumn)
        val str = resultRow.getField(inIndex) as String?
        if (str.isNullOrBlank()){
            if(tsData.ruleId.isBlank()){
                tsData.ruleId = "functor--NotLike_field--$field:$str is empty"
            }else{
                tsData.ruleId = tsData.ruleId + ";" + "functor--NotLike_field--$field:$str is empty"
            }

            val split = recallColumn.split("###")
            val list = split.toMutableList()
            list.removeAt(list.size - 1)
            list.add(tsData.toString())
            val newRecallValue = list.joinToString("###")
            row.setField(6,newRecallValue)
            return true
        }
        val index = str.indexOf(value)
        return if(index == -1){
            if(tsData.ruleId.isBlank()){
                tsData.ruleId = "functor--NotLike_field--$field:$str is not contain $value"
            }else{
                tsData.ruleId = tsData.ruleId + ";" + "functor--NotLike_field--$field:$str is not contain $value"
            }

            val split = recallColumn.split("###")
            val list = split.toMutableList()
            list.removeAt(list.size - 1)
            list.add(tsData.toString())
            val newRecallValue = list.joinToString("###")
            row.setField(6,newRecallValue)
            true
        }else{
            false
        }
    }
}
