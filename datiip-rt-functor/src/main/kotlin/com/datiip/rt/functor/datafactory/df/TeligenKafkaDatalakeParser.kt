package com.datiip.rt.functor.datafactory.df

import com.datiip.rt.metadata.model.Datalake
import com.fasterxml.jackson.databind.JsonNode

/**
 * teligen kafka存储配置信息解析
 *
 * created by Xiao Zeng on 2020/8/10
 */
class TeligenKafkaDatalakeParser : AbstractDatalakeParser() {


    override fun parse(json: JsonNode): Datalake? {
        val res = json["result"]
        val tableType = res["type"].textValue()
        return if (tableType == "TeligenKafka") {
            val resourceId = res["resourceId"].textValue()
            val driverMsg = res["driverMsg"]
            val url = driverMsg["url"].textValue()
            val properties: MutableMap<String, Any> = mutableMapOf()
            properties["bootstrap.servers"] = url
            Datalake(resourceId, "kafka", properties)
        } else {
            this.next?.parse(json)
        }
    }
}

