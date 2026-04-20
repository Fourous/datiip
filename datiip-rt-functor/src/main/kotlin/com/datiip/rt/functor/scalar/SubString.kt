/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.scalar

import org.apache.flink.types.Row
import java.io.Serializable

/**
 * 字段截取算子
 *
 * Created by YouWei Zhang on 2020/4/5.
 */
class SubString(
        incolumns: List<Int>,
        outcolumns: List<Int>,
        properties: Map<String, Any>
) : ScalarFunctor, Serializable {

    /**
     * 字段截取的起始位置
     */
    val start: Int = properties["start"] as Int

    /**
     * 字段截取的终止位置
     */
    val end: Int = properties["length"] as Int + start

    /**
     * 待截取的列的下标
     */
    val inIndex = incolumns[0]

    /**
     * 输出字段的写入位置
     */
    val outIndex = outcolumns[0]

    override operator fun invoke(row: Row) {
        row.setField(outIndex, (row.getField(inIndex) as String?)?.substring(start, end))
    }
}
