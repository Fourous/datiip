package com.datiip.rt.common.function.metric

/**
 * metric计数器接口
 *
 * created by Xiao Zeng on 2021/1/6
 */
interface Counter<T> {
    fun inc(var1: T)
    fun dec(var1: T)
    fun getCount(var1: T): Long
}
