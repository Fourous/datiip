/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet.kafka

import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.model.Serializer
import org.apache.flink.streaming.util.serialization.KeyedSerializationSchema
import org.apache.flink.types.Row
import java.io.Serializable

/**
 * kafka序列化器父类
 *
 * Created by YouWei Zhang on 2020/4/14.
 */
abstract class AbstractSerializer : KeyedSerializationSchema<Row>, Serializable {

    /**
     * 配置序列化器
     *
     * @param modelID 模型id
     * @param metadata 资源结构信息
     * @param conf 序列化器
     */
    abstract fun configure(modelID: String, metadata: MetaData, conf: Serializer)
}
