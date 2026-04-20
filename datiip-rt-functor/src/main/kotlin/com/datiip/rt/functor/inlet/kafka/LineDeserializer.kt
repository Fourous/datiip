/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.inlet.kafka

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.model.Deserializer
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import java.io.Serializable
import java.nio.charset.Charset

/**
 * 原始数据反序列化器
 *
 * Created by YouWei Zhang on 2020/4/16.
 */
class LineDeserializer : AbstractDeserializer(), Serializable {

    companion object {
        data class TableInfo(val tableName: String, val columnNum: Int) : Serializable
    }

    private lateinit var topicInfoM: Map<String, TableInfo>
    private var cspilt: Regex = ",".toRegex()
    private lateinit var charset: Charset
    private var charsetStr: String = "utf-8"
    private lateinit var resourceID: String
    private val logger = LoggerFactory.getLogger(LineDeserializer::class.java)

    override fun configure(modelID: String, resourceID: String, metadata: MetaData, conf: Deserializer) {
        // 读取表结构信息
        topicInfoM = metadata.tables.map {
            val topicName = if (it.alias.isEmpty()) it.name else it.alias
            logger.info("line deserializer tableName: ${it.name}===========columns:${it.columns}")
            topicName to TableInfo(it.name, it.columns.size)
        }.toMap()
        if (resourceID.isEmpty()) throw IllegalArgumentException("origin kafka topic must have a resourceID.")
        logger.info("line deserializer resourceID: $resourceID")
        this.resourceID = resourceID
        // 设定字符格式
        charsetStr = conf.properties["charset"] as String? ?: "utf-8"
        // 设定分隔符，进行必要的转义。否则后续可能导致分割失败
        cspilt = (conf.properties["csplit"] as String? ?: ",")
            .replace("\\", "\\\\").replace("*", "\\*")
            .replace("+", "\\+").replace("|", "\\|")
            .replace("{", "\\{").replace("}", "\\}")
            .replace("(", "\\(").replace(")", "\\)")
            .replace("[", "\\[").replace("]", "\\]")
            .replace("^", "\\^").replace("$", "\\$")
            .replace("?", "\\?").replace(".", "\\.")
            .replace("&", "\\&").toRegex()
    }

    /**
     * 对原始数据进行反序列化
     */
    override fun deserialize(
        messageKey: ByteArray?,
        message: ByteArray?,
        topic: String,
        partition: Int,
        offset: Long
    ): Row? {
        // 丢弃空数据
        if (message == null) return null
        // 不存在表结构信息的数据将无法解析，返回null
        val topicInfo = topicInfoM[resourceID] ?: return null
        //logger.info("LineDeserializer--------------resourceID:$resourceID--------topicInfo:${topicInfo}")
        if (!(::charset.isInitialized)) {
            charset = Charset.forName(charsetStr)
        }

        // 通过分隔符对数据进行分割
        val columns = String(message, charset).split(cspilt).toMutableList()
        if (columns.size != 1) {
            //columns.removeAt(columns.size - 1)
            // 如果数据与表结构对不上，则丢弃
            if (columns.size != topicInfo.columnNum) return null
        }

        //logger.info("LineDeserializer----------------cspilt:$cspilt")
        //logger.info("LineDeserializer----------------data size------${columns.size}")
        //logger.info("LineDeserializer----------------columnNum------${topicInfo.columnNum}")

        // 返回解析后的数据
        val row = Row(columns.size)
        for (i in columns.indices) {
            row.setField(i, columns[i])
        }
        //logger.info("LineDeserializer--------------row--------${row}")
        val tableData = RowUtil.toTableData(row)
        //logger.info("LineDeserializer--------------tableData--------${tableData}")

        return Row.of(topicInfo.tableName, tableData)

    }
}
