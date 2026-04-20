package com.datiip.rt.functor.dataflow.math

import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/12/31
 */
class NumberResultTransformer : ResultTransformer, Serializable {

    override fun transform(result: String): String {
        return if (ValueUtil.isNumber(result)) {
            ValueUtil.toNumber(result).toString()
        } else {
            result
        }
    }
}
