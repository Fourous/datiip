/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics

import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/9/4
 */
data class StatisticRule(
    // 是否需要去重
    val distinct: Boolean,
    // 计算列所在的下标
    val statisticFieldIndex: Int,
    // 输出字段在resultData中的位置下标
    val outColumnIndex: Int
) : Serializable
