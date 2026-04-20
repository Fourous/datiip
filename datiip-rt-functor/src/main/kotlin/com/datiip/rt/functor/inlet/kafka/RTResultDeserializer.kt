/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.inlet.kafka

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.model.Deserializer
import org.apache.flink.types.Row
import java.io.Serializable

/**
 * rtw_result数据反序列化
 *
 * Created by YouWei Zhang on 2020/4/16.
 */
class RTResultDeserializer : AbstractDeserializer(), Serializable {

    override fun configure(modelID: String, resourceID: String, metadata: MetaData, conf: Deserializer) {
        // noop
    }

    override fun deserialize(
        messageKey: ByteArray?,
        message: ByteArray?,
        topic: String,
        partition: Int,
        offset: Long
    ): Row? {
        // 丢弃空数据
        if (message == null) return null
        // 将string数据反序列化为Row
        return RowUtil.fromRTData(String(message))
    }
}
