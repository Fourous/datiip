package com.datiip.rt.functor.datafactory.df

import com.datiip.rt.metadata.model.Datalake
import com.fasterxml.jackson.databind.JsonNode

/**
 * oracle存储配置信息解析
 *
 * created by Xiao Zeng on 2020/8/10
 */
class OracleDatalakeParser : AbstractDatalakeParser() {

    override fun parse(json: JsonNode): Datalake? {
        val res = json["result"]
        val tableType = res["type"].textValue()
        return if (tableType == "OracleDB") {
            val resourceId = res["resourceId"].textValue()
            val driverMsg = res["driverMsg"]
            val user = driverMsg["user"].textValue()
            val url = driverMsg["url"].textValue()
            val password = driverMsg["password"].textValue()
            val driver = driverMsg["driver"].textValue()
            val properties: MutableMap<String, Any> = mutableMapOf()
            properties["url"] = url
            properties["username"] = user
            properties["password"] = password
            properties["driverClassName"] = driver
            Datalake(resourceId, "oracle", properties)
        } else {
            this.next?.parse(json)
        }
    }
}
