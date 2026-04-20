/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.types.Row

/**
 * dataflow算子接口
 *
 * Created by YouWei Zhang on 2020/4/5.
 */
interface  DataflowFunctor {
    /**
     * 算子逻辑
     *
     * @param inputStreams 输入的数据流
     * @param missionStream 广播流
     */
    operator fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>>

    /**
     * 默认的方法，用于metric数据提取时生成唯一识别id
     * 通过反射的方式获取子类算子的[Runlet.name]作为metric唯一标识
     *
     * 子类可以通过重写此方法实现自定义的metric id
     */
    fun metricID(): String {
        try {
            val runletField = this.javaClass.getDeclaredField("runlet")
            runletField.isAccessible = true
            val runlet = runletField.get(this) as Runlet
            return runlet.name
        } catch (e: Exception) {
            e.printStackTrace()
        }
        return ""
    }
}
