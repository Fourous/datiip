package com.datiip.rt.functor.dataflow.math

import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/12/29
 */
class CalculateNodeTransformation(val columns: List<String>) : Function<ExpressionNode, CalculateNode> {

    override fun apply(t: ExpressionNode): CalculateNode {
        val current = transformNode(t)
        t.leftNode?.apply {
            current.left = apply(this)
        }
        t.rightNode?.apply {
            current.right = apply(this)
        }
        return current
    }

    private fun transformNode(expressionNode: ExpressionNode): CalculateNode {
        return if (expressionNode.isOperator) {
            when (expressionNode.op) {
                '+' -> {
                    OperatorNode(PlusOperator())
                }
                '-' -> {
                    OperatorNode(MinusOperator())
                }
                '*' -> {
                    OperatorNode(MultiOperator())
                }
                '/' -> {
                    OperatorNode(DivideOperator())
                }
                else -> throw IllegalArgumentException("unknown operator ${expressionNode.op}")
            }
        } else {
            val value = expressionNode.value!!
            val parseField = when {
                isToDate(value) -> {
                    val split = value.replace("to_date(", "").replace(")", "").split(",")
                    if (split.size != 2) {
                        throw IllegalArgumentException("error to_date expression")
                    }
                    val fieldName = split[0].trim()
                    val format = split[1].trim()
                    val fieldIndex = columns.indexOf(fieldName)
                    DateValue(fieldIndex, format)
                }
                isNumber(value) -> {
                    NumberValue(value.toDouble())
                }
                else -> {
                    val index = columns.indexOf(value)
                    FieldValue(index)
                }
            }
            ValueNode(parseField)
        }
    }

    private fun isToDate(value: String): Boolean {
        return value.startsWith("to_date(")
    }

    private fun isNumber(value: String): Boolean {
        var flag = true
        var dotCount = 0
        for (c in value) {
            if (!Character.isDigit(c) && c != '.') {
                flag = false
            }
            if ('.' == c) {
                dotCount++
                if (dotCount > 1) {
                    flag = false
                }
            }
        }
        return flag
    }

    private fun isField(value: String): Boolean {
        var flag = true
        for (c in value) {
            if (!Character.isLetter(c) && c != '_') {
                flag = false
            }
        }
        return flag
    }
}
