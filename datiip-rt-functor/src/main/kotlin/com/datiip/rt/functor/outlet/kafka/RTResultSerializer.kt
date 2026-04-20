/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet.kafka

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.model.Serializer
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/16.
 */
class RTResultSerializer : AbstractSerializer(), Serializable {

    private val logger = LoggerFactory.getLogger(RTResultSerializer::class.java)
    private var tableName: String? = null

    override fun configure(modelID: String, metadata: MetaData, conf: Serializer) {
        /**
         * 读取序列化器的配置信息，如果包含tableName，则用此值替换resultTableName
         * 此序列化属性在com.datiip.rt.core.parser.OutletParser中注入，即数据需要持久化到oracle时设置
         */
        tableName = conf.properties["tableName"] as String?
    }

    /**
     * 获取需要写入的kafka topic
     *
     * @param value 流数据
     */
    override fun getTargetTopic(value: Row?): String? {
        return null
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
        logger.info("serializeValue---------${value}")
        if (value == null) return null
        if (tableName != null) {
            value.setField(4, tableName)
        }
        val resultData = value.getField(5)
        logger.info("serializeValue-------resultData--${resultData}")
        if (resultData is Row) value.setField(5, RowUtil.toTableData(resultData))
        logger.info("serializeValue-------value--${value}")
        return RowUtil.toRTData(value).toByteArray()
    }
}
