package com.datiip.rt.core.parser

/**
 * 模型、输入算子、计算算子、输出算子转换器接口
 * 可考虑使用Supplier接口
 *
 * created by Xiao Zeng on 2020/5/19
 */
interface Parser<T, U> {

    /**
     * 转换方法
     *
     * @param bean 待转换的数据
     */
    fun parse(bean: T): U
}
