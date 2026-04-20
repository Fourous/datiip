package com.datiip.rt.functor.dataflow.math

import org.apache.flink.types.Row
import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/12/29
 */
abstract class CalculateNode : Serializable {
    lateinit var left: CalculateNode
    lateinit var right: CalculateNode

    fun get(row: Row): Value<*> {
        return when (this) {
            is ValueNode -> {
                this.value
            }
            is OperatorNode -> {
                this.operator.calculate(left.get(row), right.get(row), row)
            }
            else -> throw RuntimeException("unexpected Calculate Node: ${this.javaClass}")
        }
    }
}
