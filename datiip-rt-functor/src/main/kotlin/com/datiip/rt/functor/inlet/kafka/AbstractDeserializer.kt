/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.inlet.kafka

import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.model.Deserializer
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.streaming.util.serialization.KeyedDeserializationSchema
import org.apache.flink.types.Row
import java.io.Serializable

/**
 * 反序列化器父类
 *
 * Created by YouWei Zhang on 2020/4/14.
 */
abstract class AbstractDeserializer : KeyedDeserializationSchema<Row>, Serializable {

    /**
     * 反序列化配置
     *
     * @param modelID 模型id
     * @param resourceID 资源id
     * @param metadata 表资源信息
     * @param conf 反序列化器
     */
    abstract fun configure(modelID: String, resourceID: String, metadata: MetaData, conf: Deserializer)

    /**
     * 是否达到流的终点，即流是否结束。
     * 对于此系统，数据是无限流，没有终点
     *
     * @param nextElement 数据
     */
    override fun isEndOfStream(nextElement: Row?): Boolean {
        return false
    }

    /**
     * 获取kafka反序列化后的数据类型
     */
    override fun getProducedType(): TypeInformation<Row> {
        return TypeInformation.of(Row::class.java)
    }
}
