/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.diversion2

import org.apache.flink.types.Row
import java.io.Serializable

/**
 * 分流规则父类
 *
 * Created by YouWei Zhang on 2020/5/8.
 */
abstract class DiversionRule() : Serializable {
    private var refTimes: Int = 0

    /**
     * 生成过滤规则标识
     */
    abstract fun getTargets(row: Row): Set<String>

    /**
     * 获取当前分流规则的计数
     */
    fun getRefTimes(): Int { return refTimes }

    /**
     * 规则计数器+1
     */
    fun refTimesIncr() { refTimes++ }

    /**
     * 规则计数器-1，为0时会被移除
     */
    fun refTimesDec() { refTimes-- }
}
