package com.datiip.rt.functor.dataflow.math

import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/12/31
 */
interface ResultTransformer : Serializable {

    fun transform(result: String): String
}
