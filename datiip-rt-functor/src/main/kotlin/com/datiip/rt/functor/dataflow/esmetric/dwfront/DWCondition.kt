package com.datiip.rt.functor.dataflow.esmetric.dwfront

import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode
import java.io.Serializable

/**
 * @ClassName DWCondition
 * @Description
 * @Author huyukang
 * @Date 2021/8/17  9:33
 **/
class DWCondition(
    percentage: String,
    fileNum: String,
    times: ArrayNode,
    resources: ArrayNode
) : Serializable {
    val tableNameValueM: MutableMap<String, String> = mutableMapOf()
    val tableNameIdM: MutableMap<String, String> = mutableMapOf()
    val tableNameBeginTimeM: MutableMap<String, String> = mutableMapOf()
    var percentageDouble: Double = 0.0
    var num: Int = 0
    val timeNoStartM: MutableMap<String, String> = mutableMapOf()
    val timeNoEndM: MutableMap<String, String> = mutableMapOf()
    val timeNoSet: MutableSet<String> = mutableSetOf()

    init {
        percentageDouble = percentage.toDouble()
        num = fileNum.toInt()
        times.forEach {
            val timeScopeNo = (it["timeScopeNo"] as TextNode).textValue()
            val startTime = (it["startTime"] as TextNode).textValue()
            val endTime = (it["endTime"] as TextNode).textValue()
            timeNoStartM[timeScopeNo] = startTime
            timeNoEndM[timeScopeNo] = endTime
            timeNoSet.add(timeScopeNo)
        }

        resources.forEach {
            val tableName = (it["resourceID"] as TextNode).textValue()
            val metricValueColumn = (it["metricValueColumn"] as TextNode).textValue()
            val metricIdColumn = (it["metricIdColumn"] as TextNode).textValue()
            val beginTimeColumn = (it["beginTimeColumn"] as TextNode).textValue()
            tableNameValueM[tableName] = metricValueColumn
            tableNameIdM[tableName] = metricIdColumn
            tableNameBeginTimeM[tableName] = beginTimeColumn
        }
    }
}
