package com.datiip.rt.functor.dataflow.math

import org.apache.flink.types.Row
import java.io.Serializable
import java.util.Stack
import java.util.regex.Pattern

/**
 * created by Xiao Zeng on 2020/12/25
 */
class Expression private constructor(var root: CalculateNode) : Serializable {

    fun get(row: Row): String {
        return root.get(row).getStringValue(row)
    }


    companion object {

        fun of(expression: String, columns: List<String>): Expression {
            val root = toPolishNotation(expression).transform(CalculateNodeTransformation(columns))
            return Expression(root)
        }

        private val pattern: Pattern = Pattern.compile("to_date\\([a-z|A-Z|_]*,\"[a-z|A-Z|\\-|\\d|:|\\s]*\"\\)")

        private fun toPolishNotation(expression: String): ExpressionNode {
            val operatorStack = Stack<ExpressionNode>()
            val valueStack = Stack<ExpressionNode>()
            // 处理to_date表达式
            val matcher = pattern.matcher(expression)
            val toDateList = mutableListOf<String>()
            while (matcher.find()) {
                val toDate = matcher.group()
                toDateList.add(toDate)
            }
            val tempExpression = expression.replace(pattern.toRegex(), "@")
            val len = tempExpression.length
            var i = len
            var c: Char
            var tempChar: Char
            var lastIndex: Int
            // 处理括号
            while (i-- > 0) {
                c = tempExpression[i]
                if (Character.isDigit(c) || c == '.') {
                    // 如果是数字，直接入数值栈
                    lastIndex = readNumberReverse(tempExpression, i)
                    val numberString = tempExpression.substring(lastIndex, i + 1)
                    valueStack.push(ExpressionNode(numberString, null, false))
                    // 下标移动到数字字符串的结束位置
                    i = lastIndex
                } else if (isOperator(c)) {
                    // 操作符栈入栈
                    while (operatorStack.isNotEmpty() && operatorStack.peek().op != ')' && priorityCompare(c, operatorStack.peek().op!!) < 0) {
                        val parent = operatorStack.pop()
                        val left = valueStack.pop()
                        val right = valueStack.pop()
                        parent.leftNode = left
                        parent.rightNode = right
                        valueStack.push(parent)
                    }
                    operatorStack.push(ExpressionNode(null, c, true))
                } else if (c == ')') {
                    // 如果是(，直接入操作栈
                    operatorStack.push(ExpressionNode(null, c, true))
                } else if (c == '(') {
                    // 如果是)，找到匹配的(,将中间的表达式解析成Tree
                    while ((operatorStack.pop().op.apply { tempChar = this!! }) != ')') {
                        val parent = ExpressionNode(null, tempChar, true)
                        val left = valueStack.pop()
                        val right = valueStack.pop()
                        parent.leftNode = left
                        parent.rightNode = right
                        valueStack.push(parent)
                        if (operatorStack.isEmpty()) throw IllegalArgumentException("wrong math expression.")
                    }
                } else if (c == ' ') {
                    // ignored
                } else if (c == '"') {
                    // ignored
                } else if (c == '@') {
                    if (toDateList.isEmpty()) throw IllegalArgumentException("unknown character: @")
                    val toDate = toDateList.removeAt(toDateList.size - 1)
                    valueStack.push(ExpressionNode(toDate, null, false))
                } else if (Character.isLetter(c) || c == '_') {
                    // 如果是属性，直接入数值栈
                    lastIndex = readFieldReverse(tempExpression, i)
                    val fieldString = tempExpression.substring(lastIndex, i + 1)
                    valueStack.push(ExpressionNode(fieldString, null, false))
                    // 下标移动到属性字符串的结束位置
                    i = lastIndex
                } else {
                    throw IllegalArgumentException("unknown character $c")
                }
            }
            // 处理乘除法
            val operatorToRemove = mutableListOf<ExpressionNode>()
            for (index in operatorStack.indices) {
                val node = operatorStack[index]
                if (node.op == '*' || node.op == '/') {
                    val left = valueStack[index]
                    val right = valueStack[index + 1]
                    node.leftNode = left
                    node.rightNode = right
                    valueStack[index] = node
                    valueStack.removeAt(index + 1)
                    operatorToRemove.add(node)
                }
            }
            operatorStack.removeAll(operatorToRemove)
            // 合并表达树
            var tempNode: ExpressionNode? = null
            while (operatorStack.isNotEmpty() && operatorStack.pop().apply { tempNode = this } != null) {
                val left = valueStack.pop()
                val right = valueStack.pop()
                tempNode!!.leftNode = left
                tempNode!!.rightNode = right
                valueStack.push(tempNode)
            }
            if (valueStack.size != 1) throw IllegalArgumentException("value and operator does not matched.")
            // 返回根节点
            return valueStack.pop()
        }

        private fun isOperator(str: Char): Boolean {
            return str == '+' || str == '-' || str == '*' || str == '/'
        }

        private fun priorityCompare(operator1: Char, operator2: Char): Int {
            return when (operator1) {
                '+', '-' -> {
                    if (operator2 == '*' || operator2 == '/') {
                        -1
                    } else {
                        0
                    }
                }
                '*', '/' -> {
                    if (operator2 == '+' || operator2 == '-') {
                        1
                    } else {
                        0
                    }
                }
                else -> 1
            }
        }

        private fun readNumberReverse(expression: String, start: Int): Int {
            var dotCount = 0
            var i = start
            while (i-- > 0) {
                val char = expression[i]
                if (!Character.isDigit(char) && '.' != char) {
                    return i + 1
                }
                if ('.' == char) {
                    dotCount++
                    if (dotCount > 1) throw IllegalArgumentException("unresolvable number ${expression.substring(i, start)}, can not have two dot in number.")
                }
            }
            return 0
        }

        private fun readFieldReverse(expression: String, start: Int): Int {
            var i = start
            while (i-- > 0) {
                val char = expression[i]
                if (!Character.isLetter(char) && '_' != char) {
                    return i + 1
                }
            }
            return 0
        }
    }
}
