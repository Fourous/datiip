package com.datiip.rt.functor.datafactory.df

import com.datiip.rt.metadata.model.Datalake
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ArrayNode

/**
 * huawei kafka配置信息解析
 *
 * created by Xiao Zeng on 2020/8/10
 */
class HuaweiKafkaDatalakeParser : AbstractDatalakeParser() {

    override fun parse(json: JsonNode): Datalake? {
        val res = json["result"]
        val tableType = res["type"].textValue()
        return if (tableType == "Kafka") {
            val resourceId = res["resourceId"].textValue()
            val driverMsg = res["driverMsg"]
            val metaData = res["metaData"] as ArrayNode
            var isSecurity: String? = null
            var domainName: String? = null
            var securityProtocol: String? = null
            var serviceName: String? = null
            for (node in metaData) {
                val tag = node["tag"].textValue()
                val value = node["value"].textValue()
                if ("isSecurity" == tag) {
                    isSecurity = value
                }
                if ("domain-name" == tag) {
                    domainName = value
                }
                if ("security-protocol" == tag) {
                    securityProtocol = value
                }
                if ("service-name" == tag) {
                    serviceName = value
                }
            }
            val url = driverMsg["url"].textValue()
            val properties: MutableMap<String, Any> = mutableMapOf()
            properties["bootstrap.servers"] = url
            if (isSecurity == "1") {
                properties["kerberos.domain.name"] = domainName ?: ""
                properties["sasl.kerberos.service.name"] = serviceName ?: ""
                properties["security.protocol"] = securityProtocol ?: ""
            }
            Datalake(resourceId, "kafka", properties)
        } else {
            this.next?.parse(json)
        }
    }
}

