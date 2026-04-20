package com.datiip.rt.functor.dataflow.math

import java.io.Serializable
import java.text.SimpleDateFormat

/**
 * created by Xiao Zeng on 2020/12/31
 */
class DateResultTransformer : ResultTransformer, Serializable {

    private val sdf = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")

    override fun transform(result: String): String {
        return sdf.format(ValueUtil.toDate(result))
    }
}
