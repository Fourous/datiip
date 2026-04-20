package com.datiip.rt.functor.datafactory.df

/**
 * 表字段信息
 *
 * created by Xiao Zeng on 2020/8/11
 */
class ColumnInformation(
    // 字段名称
    val columnName: String,
    // 字段类型
    val type: String,
    // 字段排序序号
    val index: Int
) : Comparable<ColumnInformation> {

    override fun compareTo(other: ColumnInformation): Int {
        return if (this.index < other.index) {
            -1
        } else if (this.index > other.index) {
            1
        } else {
            0
        }
    }
}
