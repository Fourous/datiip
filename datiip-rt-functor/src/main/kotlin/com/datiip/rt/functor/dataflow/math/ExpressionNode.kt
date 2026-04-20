package com.datiip.rt.functor.dataflow.math

import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/12/28
 */
class ExpressionNode(
    val value: String? = null,
    val op: Char? = null,
    val isOperator: Boolean
) {
    var leftNode: ExpressionNode? = null
    var rightNode: ExpressionNode? = null

    fun <T> transform(transformation: Function<ExpressionNode, T>): T {
        return transformation.apply(this)
    }
}
