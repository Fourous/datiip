package com.datiip.rt.functor.dataflow.extract.row

/**
 * created by Xiao Zeng on 2020/9/15
 */
enum class SameValueTypeEnum {
    /**
     * 排序列值相同的返回一条记录
     */
    DISTINCT,
    /**
     * 排序列值相同的返回所有记录
     */
    ALL,
    /**
     * 排序列值相同的按值分组排序返回所有记录
     */
    GROUP
}
