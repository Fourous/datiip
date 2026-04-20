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
 * 分流数据序列化器
 *
 * Created by YouWei Zhang on 2020/4/14.
 */
class DiversionSerializer : AbstractSerializer(), Serializable {

    override fun configure(modelID: String, metadata: MetaData, conf: Serializer) {
        // noop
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
        if (value == null) return null

        return RowUtil.toRTData(value).toByteArray()
    }
}
