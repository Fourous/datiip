/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.metadata.model.Outlet
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.types.Row

/**
 * 输出算子接口
 *
 * Created by YouWei Zhang on 2020/4/12.
 */
interface OutletFunctor {

    /**
     * 输出算子逻辑
     *
     * @param inputStreams 输入的流集合
     * @param missionStream 广播流
     */
    operator fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    )

    /**
     *  获取入库的流
     */
    fun invoke2(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>>

    /**
     * 默认的方法，用于metric数据提取时生成唯一识别id
     * 通过反射的方式获取子类算子的[Outlet.name]作为metric唯一标识
     *
     * 子类可以通过重写此方法实现自定义的metric id
     */
    fun metricID(): String {
        try {
            val outletField = this.javaClass.getDeclaredField("outlet")
            outletField.isAccessible = true
            val outlet = outletField.get(this) as Outlet
            return outlet.name
        } catch (e: Exception) {
            e.printStackTrace()
        }
        return ""
    }
}
