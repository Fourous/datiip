/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.inlet

import com.datiip.rt.common.FlinkStream
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
import org.apache.flink.types.Row

/**
 * 输入算子接口
 *
 * Created by YouWei Zhang on 2020/4/8.
 */
interface InletFunctor {
    /**
     * 读取算子实现接口
     *
     * @param env flink执行环境
     * @param missionStream 广播流，数据来源于netty通信算子。
     * flink引擎服务发送的数据将会被netty算子接收，然后通过广播流的形式传递给后续的算子
     */
    operator fun invoke(
            env: StreamExecutionEnvironment,
            missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>>
}
