package com.datiip.rt.common.function.metric

import java.io.Serializable

/**
 * metric指标数据父类
 *
 * created by Xiao Zeng on 2021/1/6
 */
open class Metric(
    // metric唯一识别
    val metricID: String,
    // 新增的metric数据条数
    var delta: Long
) : Serializable {
    override fun toString(): String {
        return "Metric(metricID='$metricID', delta=$delta)"
    }
}
