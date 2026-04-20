package com.datiip.rt.functor.dataflow.esmetric.delayrate

import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode
import java.io.Serializable

/**
 * @ClassName DelayRateCondition
 * @Description
 * @Author huyukang
 * @Date 2021/11/15  15:53
 **/

class DelayRateCondition(
    timeDimention: String,
    resources: ArrayNode,
    delayMetrics: ArrayNode
) : Serializable {
    val tableNameBusiBeginTimM: MutableMap<String, String> = mutableMapOf()
    val tableNameBeginTimeM: MutableMap<String, String> = mutableMapOf()
    var dimension: String = ""
    val tableNameIdM: MutableMap<String, String> = mutableMapOf()
    val tableNameDataDourceM: MutableMap<String, String> = mutableMapOf()
    val delayMetricIds: MutableSet<String> = mutableSetOf()

    init {

        dimension = timeDimention

        resources.forEach {
            val tableName = (it["resourceID"] as TextNode).textValue()
            val beginTimeColumn = (it["beginTimeColumn"] as TextNode).textValue()
            val busiBeginTimeColumn = (it["busiBeginTimeColumn"] as TextNode).textValue()
            val metricIdColumn = (it["metricIdColumn"] as TextNode).textValue()
            val dataSourceColumn = (it["dataSourceColumn"] as TextNode).textValue()

            tableNameBeginTimeM[tableName] = beginTimeColumn
            tableNameBusiBeginTimM[tableName] = busiBeginTimeColumn
            tableNameIdM[tableName] = metricIdColumn
            tableNameDataDourceM[tableName] = dataSourceColumn
        }

        delayMetrics.forEach {
            val metricId = (it as TextNode).textValue()
            delayMetricIds.add(metricId)
        }
    }
}
