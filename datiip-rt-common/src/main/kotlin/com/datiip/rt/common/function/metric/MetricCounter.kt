package com.datiip.rt.common.function.metric

import java.io.Serializable
import java.util.concurrent.ConcurrentHashMap

/**
 * metric计数器
 * 批量存储时需要使用到计数器，统计数据累计的条数，根据批量写入规则进行触发实际的数据写入
 *
 * created by Xiao Zeng on 2021/1/6
 */
class MetricCounter<T : Metric> : Counter<T>, Serializable {
    /**
     * 数据条数累积记录器，可能存在flink sink线程和scheduler定时线程同时写入导致的数据不一致的情况
     *
     * key ---> metricID
     * value ---> 总的条数
     */
    private val countM = ConcurrentHashMap<String, Long>()

    /**
     * 增加metric指定的条数
     *
     * @param var1 SideOutput传递的metric数据
     */
    override fun inc(var1: T) {
        // 根据metricID累加已发送的数据条数
        val metricID = var1.metricID
        val delta = var1.delta
        countM.merge(metricID, delta) { t, u -> t + u }
    }

    /**
     * 将去metric指定的条数
     *
     * @param var1 SideOutput传递的metric数据
     */
    override fun dec(var1: T) {
        // 根据metricID扣除已发送的数据条数
        val metricID = var1.metricID
        val delta = var1.delta
        countM.computeIfPresent(metricID) { _, u -> u - delta }
    }

    /**
     * 获取已累积的数据条数
     *
     * @param var1 SideOutput传递的metric数据，此处仅用到了[Metric.metricID]作为唯一识别
     */
    override fun getCount(var1: T): Long {
        // 根据metricID获取已累积的数据条数
        val metricID = var1.metricID
        return countM.getOrDefault(metricID, 0)
    }
}
