/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow

/**
 * dataflow算子类型枚举
 *
 * created by Xiao Zeng on 2020/4/13
 */
enum class DataFlowType(val value: String) {
    // 格式转换算子，主要用于etl，搭配scalar算子使用
    MAP_LAMBDA("mapLambda"),
    // flink流处理算子
    DATA_FLOW("dataflow")
}
