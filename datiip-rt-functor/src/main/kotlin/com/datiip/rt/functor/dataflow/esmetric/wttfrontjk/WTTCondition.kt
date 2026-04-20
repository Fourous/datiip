package com.datiip.rt.functor.dataflow.esmetric.wttfrontjk

import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode
import java.io.Serializable
import java.util.concurrent.TimeUnit

/**
 * @ClassName WTTCondition
 * @Description
 * @Author huyukang
 * @Date 2021/8/2  17:16
 **/

class WTTCondition(
    times: ArrayNode,
    resources: ArrayNode
) : Serializable {
    val tableNameTypeM: MutableMap<String, String> = mutableMapOf()
    val tableNameNeNameM: MutableMap<String, String> = mutableMapOf()
    val tableNameIdM: MutableMap<String, String> = mutableMapOf()
    val tableNameValueM: MutableMap<String, String> = mutableMapOf()
    val tableNameBeginTimeM: MutableMap<String, String> = mutableMapOf()
    val timeNoStartM: MutableMap<String, String> = mutableMapOf()
    val timeNoEndM: MutableMap<String, String> = mutableMapOf()
    val timeNoSet: MutableSet<String> = mutableSetOf()


    init {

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
            val metricTypeColumn = (it["metricTypeColumn"] as TextNode).textValue()
            val neNameColumn = (it["neNameColumn"] as TextNode).textValue()
            val metricIdColumn = (it["metricIdColumn"] as TextNode).textValue()
            val metricValueColumn = (it["metricValueColumn"] as TextNode).textValue()
            val beginTimeColumn = (it["beginTimeColumn"] as TextNode).textValue()
            tableNameTypeM[tableName] = metricTypeColumn
            tableNameNeNameM[tableName] = neNameColumn
            tableNameIdM[tableName] = metricIdColumn
            tableNameValueM[tableName] = metricValueColumn
            tableNameBeginTimeM[tableName] = beginTimeColumn
        }
    }
}
