/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common

import com.datiip.rt.metadata.MetaData
import org.apache.flink.streaming.api.datastream.DataStream

/**
 * Created by YouWei Zhang on 2020/4/7.
 */
data class FlinkStream<T>(
    // 存储原始资源的表结构信息
    val metadata: MetaData,
    // flink datastream，实际的数据流
    val dataStream: DataStream<T>
)
