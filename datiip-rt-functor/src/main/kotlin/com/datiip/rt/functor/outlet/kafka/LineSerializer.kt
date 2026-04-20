/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet.kafka

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.model.Serializer
import org.apache.flink.types.Row
import java.io.Serializable

/**
 * 原始数据序列化器
 *
 * Created by YouWei Zhang on 2020/4/16.
 */
class LineSerializer : AbstractSerializer(), Serializable {
    private lateinit var tableTopicM: Map<String, String>
    private var csplit: String = ","
    private var rebuild: Boolean = false

    override fun configure(modelID: String, metadata: MetaData, conf: Serializer) {
        // 初始化资源表结构信息
        tableTopicM = metadata.tables.map {
            it.name to if (it.alias.isEmpty()) it.name else it.alias
        }.toMap()

        // 初始化数据分隔符
        csplit = conf.properties["csplit"] as String? ?: "|++|"
        // 是否需要重构
        rebuild = !csplit.equals("|++|")
    }

    /**
     * 获取需要写入的kafka topic
     *
     * @param value 流数据
     */
    override fun getTargetTopic(value: Row?): String? {
        if (value == null) return null

        val tableName = value.getField(0) as String

        return tableTopicM[tableName]
    }

    /**
     * 获取kafka数据写入的key
     *
     * @param value 流数据
     */
    override fun serializeKey(value: Row?): ByteArray? {
        return null
    }

    /**
     * 序列化数据到kafka
     *
     * @param value 流数据
     */
    override fun serializeValue(value: Row?): ByteArray? {
        if (value == null) return null

        val tableData = value.getField(1) as String
        if (rebuild) {
            // 默认的原始数据使用|++|分隔，如果设定的分隔符不是|++|，则需要对tableData原始数据进行转换
            return RowUtil.joinToString(RowUtil.fromTableData(tableData), csplit).toByteArray()
        }

        return tableData.toByteArray()
    }
}
