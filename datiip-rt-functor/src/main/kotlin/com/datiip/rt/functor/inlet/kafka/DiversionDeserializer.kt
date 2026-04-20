/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.inlet.kafka

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.model.Deserializer
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import java.io.Serializable

/**
 * 分流数据反序列化器
 *
 * Created by YouWei Zhang on 2020/4/14.
 */
class DiversionDeserializer : AbstractDeserializer(), Serializable {

    private lateinit var modelID: String
    private lateinit var tableColumnNumM: Map<String, Int>
    private val logger = LoggerFactory.getLogger(DiversionDeserializer::class.java)
    override fun configure(modelID: String, resourceID: String, metadata: MetaData, conf: Deserializer) {
        this.modelID = modelID
        tableColumnNumM = metadata.tables.map { it.name to it.columns.size }.toMap()
    }

    override fun deserialize(
        messageKey: ByteArray?,
        message: ByteArray?,
        topic: String,
        partition: Int,
        offset: Long
    ): Row? {

        logger.info("DiversionDeserializer------message---------$message")
        // 过滤空数据
        if (message == null) return null

        val row = RowUtil.fromRTData(String(message))

        val tableName = row.getField(0) as String
        val missions = row.getField(1) as String
        val tableData = row.getField(2) as String
        // 分流任务会根据所有的过滤规则进行数据过滤，同一条数据可能会被多条规则命中
        // 命中的数据的mission位置的数据结构如下： modelID1:missionID1,modelID2:missionID2....
        // 这里将同一个模型的数据进行分组提取
        val modelMissionsM = missions.split(",").map {
            val (modelID, missionID) = it.split(":")
            modelID to missionID
        }.groupBy { it.first }
        // 只取属于本模型的数据，其它模型的数据直接丢弃
        val missionList = modelMissionsM[modelID]?.map { it.second } ?: return null
        // 将missionID列表通过,拼接
        return Row.of(tableName, modelID, missionList.joinToString(","), tableData)
    }
}
