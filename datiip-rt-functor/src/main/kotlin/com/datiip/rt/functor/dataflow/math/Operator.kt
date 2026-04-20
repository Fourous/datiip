package com.datiip.rt.functor.dataflow.math

import org.apache.flink.types.Row
import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/12/25
 */
interface Operator : Serializable {

    fun calculate(left: Value<*>, right: Value<*>, row: Row): Value<*>
}
