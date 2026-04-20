package com.datiip.rt.functor.datafactory.df

import com.datiip.rt.functor.datafactory.DataFactoryService
import com.datiip.rt.functor.datafactory.entity.Resource
import com.datiip.rt.metadata.Column
import com.fasterxml.jackson.databind.node.ArrayNode

/**
 * kafka表资源信息解析
 *
 * created by Xiao Zeng on 2020/8/10
 */
class KafkaResourceParser(
    private val dataFactoryService: DataFactoryService
) : AbstractResourceParser() {

    override fun parse(columnJsonArray: ArrayNode, dbResourceID: String, dbResourceType: String, tableResourceID: String, tableType: String, tableName: String): Resource? {
        return if ((dbResourceType == "Kafka" || dbResourceType == "TeligenKafka") && tableType == "HcpTable") {
            val columns: MutableList<Column> = mutableListOf()
            for (node in columnJsonArray) {
                var columnName = node["sjxywmc"].textValue()
                if(columnName.isNullOrEmpty()){
                    columnName = node["sjxbsf"].textValue()
                }
                val type = node["sjxsjlx"]?.textValue() ?: "string"
                columns.add(Column(columnName, type))
            }
            val dalatake = dataFactoryService.getDatalake(dbResourceID)
            Resource(tableResourceID, columns, tableName, dalatake)
        } else {
            this.next?.parse(columnJsonArray, dbResourceID, dbResourceType, tableResourceID, tableType, tableName)
        }
    }
}
