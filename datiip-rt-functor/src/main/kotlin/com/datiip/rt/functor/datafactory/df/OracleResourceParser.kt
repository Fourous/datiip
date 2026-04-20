package com.datiip.rt.functor.datafactory.df

import com.datiip.rt.functor.datafactory.DataFactoryService
import com.datiip.rt.functor.datafactory.entity.Resource
import com.datiip.rt.metadata.Column
import com.fasterxml.jackson.databind.node.ArrayNode

/**
 * oracle表资源结构信息解析
 *
 * created by Xiao Zeng on 2020/8/10
 */
class OracleResourceParser(
    private val dataFactoryService: DataFactoryService
) : AbstractResourceParser() {

    override fun parse(columnJsonArray: ArrayNode, dbResourceID: String, dbResourceType: String, tableResourceID: String, tableType: String, tableName: String): Resource? {
        return if (dbResourceType == "OracleDB" && tableType == "HcpTable") {
            val columns: MutableList<Column> = mutableListOf()
            for (node in columnJsonArray) {
                var columnName = node["sjxbsf"].textValue()
                if(columnName.isNullOrEmpty()){
                    columnName = node["sjxywmc"].textValue()
                }
                val type = node["sjxsjlx"].textValue() ?: "string"
                columns.add(Column(columnName, type))
            }
            val dalatake = dataFactoryService.getDatalake(dbResourceID)
            val tbName = if (tableName.contains(".")){
                tableName.substring(tableName.indexOf(".") + 1)
            } else {
                tableName
            }
            Resource(tableResourceID, columns, tbName, dalatake)
        } else {
            this.next?.parse(columnJsonArray, dbResourceID, dbResourceType, tableResourceID, tableType, tableName)
        }
    }
}
