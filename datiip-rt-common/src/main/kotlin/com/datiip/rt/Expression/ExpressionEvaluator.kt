package com.datiip.rt.Expression

import com.alibaba.druid.util.StringUtils
import com.datiip.rt.Expression.ExpressionException
import com.datiip.rt.Expression.ExpressionNode
import com.datiip.rt.Expression.ExpressionNodeType
import com.datiip.rt.Expression.ExpressionParser
import java.util.*
import java.util.regex.Pattern
import kotlin.collections.ArrayList

/**
 * 解析公式并返回结果的类
 */
class ExpressionEvaluator {

    companion object {     /**
     * 将算术表达式转换为逆波兰表达式
     *
     * @param expression 要计算的表达式,如"1+2+3+4"
     * @return
     */
    fun parseExpression(expression: String?): List<ExpressionNode?> {
        if (StringUtils.isEmpty(expression)) {
            return ArrayList<ExpressionNode>()
        }

        val listOperator: MutableList<ExpressionNode> = ArrayList(10)
        val stackOperator = Stack<ExpressionNode>()
        val expParser = ExpressionParser(expression.toString())
        var beforeExpNode: ExpressionNode? = null // 前一个节点
        var unitaryNode: ExpressionNode? = null // 一元操作符

        // 是否需要操作数
        var requireOperand = false

        while (true) {
            val expNode = expParser.readNode() ?: break
            if (expNode.type === ExpressionNodeType.Numeric
                || expNode.type === ExpressionNodeType.String
                || expNode.type === ExpressionNodeType.Date
                || expNode.type === ExpressionNodeType.Regexp
            ) {
                // 操作数， 直接加入后缀表达式中
                if (unitaryNode != null) {
                    // 设置一元操作符节点
                    expNode.unitaryNode = unitaryNode
                    unitaryNode = null
                }
                listOperator.add(expNode)
                requireOperand = false
                continue
            } else if (expNode.type === ExpressionNodeType.Count) {
                // COUNT， 直接加入操作符栈
                stackOperator.add(expNode)
                continue
            } else if (expNode.type === ExpressionNodeType.LParentheses) {
                // 左括号， 直接加入操作符栈
                stackOperator.push(expNode)
                continue
            } else if (expNode.type === ExpressionNodeType.RParentheses) {
                // 右括号则在操作符栈中反向搜索，直到遇到匹配的左括号为止，将中间的操作符依次加到后缀表达式中。
                var lpNode: ExpressionNode? = null
                while (stackOperator.size > 0) {
                    lpNode = stackOperator.pop()
                    if (lpNode.type === ExpressionNodeType.LParentheses) break
                    listOperator.add(lpNode)
                }
                if (lpNode == null || lpNode.type !== ExpressionNodeType.LParentheses) {
                    throw ExpressionException(
                        String.format(
                            "在表达式\"%s\"中没有与在位置(%s)上\")\"匹配的\"(%s)\"字符!",
                            expParser.expression,
                            expParser.position
                        )
                    )
                }
            } else {
                if (stackOperator.size == 0) {
                    // 第一个节点则判断此节点是否是一元操作符"+,-,!,("中的一个,否则其它都非法
                    if (listOperator.size == 0 && !(expNode.type === ExpressionNodeType.LParentheses
                                || expNode.type === ExpressionNodeType.Not)
                    ) {
                        // 后缀表达式没有任何数据则判断是否是一元操作数
                        unitaryNode = if (ExpressionNode.IsUnitaryNode(expNode.type)) {
                            expNode
                        } else {
                            // 丢失操作数
                            throw ExpressionException(
                                String.format(
                                    "表达式\"%s\"在位置(%s)上缺少操作数!",
                                    expParser.expression, expParser.position
                                )
                            )
                        }
                    } else {
                        // 直接压入操作符栈
                        stackOperator.push(expNode)
                    }
                    requireOperand = true // 下一个节点需要操作数
                    continue
                } else {
                    if (requireOperand) {
                        // 如果需要操作数则判断当前的是否是"+","-"号(一元操作符),如果是则继续
                        unitaryNode = if (ExpressionNode.IsUnitaryNode(expNode.type) && unitaryNode == null) {
                            expNode
                        } else {
                            // 丢失操作数
                            throw ExpressionException(
                                String.format(
                                    "表达式\"%s\"在位置({1})上缺少操作数!",
                                    expParser.expression, expParser.position
                                )
                            )
                        }
                    } else {
                        // 对前面的所有操作符进行优先级比较
                        do {
                            // 取得上一次的操作符
                            beforeExpNode = stackOperator.peek()

                            // 如果前一个操作符优先级较高，则将前一个操作符加入后缀表达式中
                            if (beforeExpNode.type !== ExpressionNodeType.LParentheses
                                && beforeExpNode.pri - expNode.pri >= 0
                            ) {
                                listOperator.add(stackOperator.pop())
                            } else {
                                break
                            }
                        } while (stackOperator.size > 0)

                        // 将操作符压入操作符栈
                        stackOperator.push(expNode)
                        requireOperand = true
                    }
                }
            }
        }

        if (requireOperand) {
            // 丢失操作数
            throw ExpressionException(
                String.format(
                    "表达式${expParser.expression}在位置(${expParser.position})上缺少操作数!",
                    expParser.expression,
                    expParser.position
                )
            )
        }
        // 清空堆栈
        while (stackOperator.size > 0) {
            // 取得操作符
            beforeExpNode = stackOperator.pop();
            if (beforeExpNode.type == ExpressionNodeType.LParentheses) {
                throw ExpressionException(
                    String.format(
                        "表达式${expParser.expression}中括号不匹配,丢失右括号!", expParser.expression,
                        expParser.position
                    )
                );
            }
            listOperator.add(beforeExpNode);
        }

        return listOperator
    }

        /**
         * 将算术表达式转换为逆波兰表达式
         *
         * @param expression 要计算的表达式,如"1+2+3+4"
         * @return
         */
        fun parseExpression(expression: String?, str: String): List<ExpressionNode?> {
            if (StringUtils.isEmpty(expression)) {
                return ArrayList<ExpressionNode>()
            }
            val newExpression = checkCountExpr(expression, str)
            val listOperator: MutableList<ExpressionNode> = ArrayList(10)
            val stackOperator = Stack<ExpressionNode>()
            val expParser = ExpressionParser(newExpression.toString())
            var beforeExpNode: ExpressionNode? = null // 前一个节点
            var unitaryNode: ExpressionNode? = null // 一元操作符

            // 是否需要操作数
            var requireOperand = false

            while (true) {
                val expNode = expParser.readNode() ?: break
                if (expNode.type === ExpressionNodeType.Numeric
                    || expNode.type === ExpressionNodeType.String
                    || expNode.type === ExpressionNodeType.Date
                    || expNode.type === ExpressionNodeType.Regexp
                    || expNode.type === ExpressionNodeType.Bool
                ) {
                    // 操作数， 直接加入后缀表达式中
                    if (unitaryNode != null) {
                        // 设置一元操作符节点
                        expNode.unitaryNode = unitaryNode
                        unitaryNode = null
                    }
                    listOperator.add(expNode)
                    requireOperand = false
                    continue
                } else if (expNode.type === ExpressionNodeType.Count) {
                    // COUNT， 直接加入操作符栈
                    stackOperator.add(expNode)
                    continue
                } else if (expNode.type === ExpressionNodeType.LParentheses) {
                    // 左括号， 直接加入操作符栈
                    stackOperator.push(expNode)
                    continue
                } else if (expNode.type === ExpressionNodeType.RParentheses) {
                    // 右括号则在操作符栈中反向搜索，直到遇到匹配的左括号为止，将中间的操作符依次加到后缀表达式中。
                    var lpNode: ExpressionNode? = null
                    while (stackOperator.size > 0) {
                        lpNode = stackOperator.pop()
                        if (lpNode.type === ExpressionNodeType.LParentheses) break
                        listOperator.add(lpNode)
                    }
                    if (lpNode == null || lpNode.type !== ExpressionNodeType.LParentheses) {
                        throw ExpressionException(
                            String.format(
                                "在表达式\"%s\"中没有与在位置(%s)上\")\"匹配的\"(%s)\"字符!",
                                expParser.expression,
                                expParser.position
                            )
                        )
                    }
                } else {
                    if (stackOperator.size == 0) {
                        // 第一个节点则判断此节点是否是一元操作符"+,-,!,("中的一个,否则其它都非法
                        if (listOperator.size == 0 && !(expNode.type === ExpressionNodeType.LParentheses
                                    || expNode.type === ExpressionNodeType.Not)
                        ) {
                            // 后缀表达式没有任何数据则判断是否是一元操作数
                            unitaryNode = if (ExpressionNode.IsUnitaryNode(expNode.type)) {
                                expNode
                            } else {
                                // 丢失操作数
                                throw ExpressionException(
                                    String.format(
                                        "表达式\"%s\"在位置(%s)上缺少操作数!",
                                        expParser.expression, expParser.position
                                    )
                                )
                            }
                        } else {
                            // 直接压入操作符栈
                            stackOperator.push(expNode)
                        }
                        requireOperand = true // 下一个节点需要操作数
                        continue
                    } else {
                        if (requireOperand) {
                            // 如果需要操作数则判断当前的是否是"+","-"号(一元操作符),如果是则继续
                            unitaryNode = if (ExpressionNode.IsUnitaryNode(expNode.type) && unitaryNode == null) {
                                expNode
                            } else {
                                // 丢失操作数
                                throw ExpressionException(
                                    String.format(
                                        "表达式\"%s\"在位置({1})上缺少操作数!",
                                        expParser.expression, expParser.position
                                    )
                                )
                            }
                        } else {
                            // 对前面的所有操作符进行优先级比较
                            do {
                                // 取得上一次的操作符
                                beforeExpNode = stackOperator.peek()

                                // 如果前一个操作符优先级较高，则将前一个操作符加入后缀表达式中
                                if (beforeExpNode.type !== ExpressionNodeType.LParentheses
                                    && beforeExpNode.pri - expNode.pri >= 0
                                ) {
                                    listOperator.add(stackOperator.pop())
                                } else {
                                    break
                                }
                            } while (stackOperator.size > 0)

                            // 将操作符压入操作符栈
                            stackOperator.push(expNode)
                            requireOperand = true
                        }
                    }
                }
            }

            if (requireOperand) {
                // 丢失操作数
                throw ExpressionException(
                    String.format(
                        "表达式${expParser.expression}在位置(${expParser.position})上缺少操作数!",
                        expParser.expression,
                        expParser.position
                    )
                )
            }
            // 清空堆栈
            while (stackOperator.size > 0) {
                // 取得操作符
                beforeExpNode = stackOperator.pop();
                if (beforeExpNode.type == ExpressionNodeType.LParentheses) {
                    throw ExpressionException(
                        String.format(
                            "表达式${expParser.expression}中括号不匹配,丢失右括号!", expParser.expression,
                            expParser.position
                        )
                    );
                }
                listOperator.add(beforeExpNode);
            }

            return listOperator
        }


        /**
         *
         * 检查表达式中是否含有COUNT函数
         */
        fun checkCountExpr(expStr: String?, str: String): String? {
            val countPat = "COUNT\\(.*,\\d{1,}\\)"
            val countCompile = Pattern.compile(countPat)
            val countMatcher = countCompile.matcher(expStr)
            var countFind = countMatcher.find()
            return if (countFind) {
                var countRegex = countMatcher.group()
                var splits = countRegex.split(",")
                var s0 = splits[0]
                var strPat = s0.substring(6)
                var s1 = splits[1]
                var strCount = s1.substring(0, s1.length - 1).toInt()
                val strCompiler = Pattern.compile(strPat)
                val strMatcher = strCompiler.matcher(str)
                var newStr = "true"
                var count = 0
                while (strMatcher.find()) {
                    count++
                }
                newStr = if (strCount <= count) {
                    "true"
                } else {
                    "false"
                }
                expStr?.replace(countRegex, newStr)
            } else {
                expStr
            }
        }


        /**
         * 对逆波兰表达式进行计算
         *
         * @param nodes
         * @return
         */
        fun CalcExpression(
            nodes: MutableList<ExpressionNode>?,
            str: String
        ): Any? {
            if (nodes == null || nodes.size == 0) return null
            if (nodes.size >= 1) {
                var index = 0
                // 储存数据
                val values: ArrayList<Any?> = ArrayList<Any?>()
                while (index < nodes.size) {
                    val node: ExpressionNode? = nodes[index]
                    when (node?.type) {
                        ExpressionNodeType.Numeric, ExpressionNodeType.String, ExpressionNodeType.Date -> {
                            var element = node.numeric
                            values.add(element)
                            index++
                        }
                        ExpressionNodeType.Regexp -> {
                            val compile = Pattern.compile(node.value)
                            val matcher = compile.matcher(str)
                            node.numeric = matcher.find()
                            values.add(node.numeric)
                            index++
                        }
                        ExpressionNodeType.Bool -> {
                            node.numeric = node.value?.toBoolean()
                            values.add(node.numeric)
                            index++
                        }
                        else -> {
                            // 二元表达式，需要二个参数， 如果是Not的话，则只要一个参数
                            var paramCount = 2
                            if (node?.type == ExpressionNodeType.Not || node?.type == ExpressionNodeType.Count) paramCount =
                                1
                            // 计算操作数的值
                            if (values.size < paramCount) {
                                throw ExpressionException("缺少操作数")
                            }
                            // 传入参数
                            val data = arrayOfNulls<Any>(paramCount)
                            run {
                                var i = 0
                                while (i < paramCount) {
                                    val valObj = values[index - paramCount + i]!!
                                    var valStr = valObj.toString()
                                    if (valObj is Boolean) {
                                        data[i] = valObj
                                    } else {
                                        val compile = Pattern.compile(valStr)
                                        val matcher = compile.matcher(str)
                                        data[i] = if (node?.type == ExpressionNodeType.Count) {
                                            var count = 0
                                            while (matcher.find()) {
                                                count++
                                            }
                                            node.count <= count
                                        } else {
                                            matcher.find()
                                        }
                                    }
                                    i++
                                }
                            }
                            // 将计算结果再存入当前节点
                            if (node != null) {
                                node?.numeric = calculate(
                                    node.type,
                                    data
                                )
                            }
                            // node.setNumeric(regexp(node.getType(), data));
                            node?.type = ExpressionNodeType.Numeric
                            // 将操作数节点删除
                            var i = 0
                            while (i < paramCount) {
                                nodes.removeAt(index - i - 1)
                                values.removeAt(index - i - 1)
                                i++
                            }
                            index -= paramCount
                        }
                    }
                }
            }


            if (nodes.size != 1) {
                throw ExpressionException("缺少操作符或操作数")
            }
            if (nodes[0] != null) {
                return nodes[0]?.numeric
            }
//            when (nodes[0]?.type) {
//                ExpressionNodeType.Date -> return nodes[0]?.numeric
//                    .toString().replace("\"", "")
//                ExpressionNodeType.Numeric,ExpressionNodeType.String -> {
//                    val compile = Pattern.compile(nodes[0]?.value)
//                    val matcher = compile.matcher(str)
//                    return matcher.find()
//                }
//            }
            throw ExpressionException("缺少操作数")
        }

        fun CalcExpression(nodes: MutableList<ExpressionNode?>): Any? {
            if (nodes == null || nodes.size == 0) return null

            if (nodes.size > 1) {
                var index = 0
                // 储存数据
                val values: ArrayList<Any?> = ArrayList<Any?>()
                while (index < nodes.size) {
                    val node: ExpressionNode? = nodes[index]
                    when (node?.type) {
                        ExpressionNodeType.Numeric, ExpressionNodeType.String, ExpressionNodeType.Date -> {
                            values.add(node.numeric)
                            index++
                        }
                        else -> {
                            // 二元表达式，需要二个参数， 如果是Not的话，则只要一个参数
                            var paramCount = 2
                            if (node?.type == ExpressionNodeType.Not) paramCount = 1
                            // 计算操作数的值
                            if (values.size < paramCount) {
                                throw ExpressionException("缺少操作数")
                            }
                            // 传入参数
                            val data = arrayOfNulls<Any>(paramCount)
                            run {
                                var i = 0
                                while (i < paramCount) {
                                    val regexp = values[index - paramCount + i]
                                    data[i] = regexp
                                    i++
                                }
                            }
                            // 将计算结果再存入当前节点
                            if (node != null) {
                                node?.numeric = calculate(
                                    node.type,
                                    data
                                )
                            }
                            //                        node.setNumeric(regexp(node.getType(), data));
                            node?.type = ExpressionNodeType.Numeric
                            // 将操作数节点删除
                            var i = 0
                            while (i < paramCount) {
                                nodes.removeAt(index - i - 1)
                                values.removeAt(index - i - 1)
                                i++
                            }
                            index -= paramCount
                        }
                    }
                }
            }


            if (nodes.size != 1) {
                throw ExpressionException("缺少操作符或操作数")
            }
            when (nodes[0]?.type) {
                ExpressionNodeType.Numeric -> return nodes[0]?.numeric
                ExpressionNodeType.String, ExpressionNodeType.Date -> return nodes[0]?.numeric
                    .toString().replace("\"", "")
            }
            throw ExpressionException("缺少操作数")
        }

        /**
         * 计算节点的值
         *
         * @param nodeType 节点的类型
         * @param data     要计算的值,有可能是两位或一位数
         * @return
         */
        fun calculate(
            nodeType: ExpressionNodeType,
            data: Array<Any?>
        ): Any? {
            var d1: Double
            var d2: Double
            var b1: Boolean
            var b2: Boolean
            var obj1: Any?
            var obj2: Any? = ""
            var str1: String
            var str2: String = ""
            when (data.size) {
                1 -> {
                    obj1 = data[0]
                    str1 = obj1.toString()
                }
                2 -> {
                    obj1 = data[0]
                    obj2 = data[1]
                    str1 = obj1.toString()
                    str2 = obj2.toString()
                }
                else -> return null
            }

            val strflag = str1.contains("\"") || str2.contains("\"")
            str1 = str1.replace("\"", "")
            str2 = str2.replace("\"", "")


            when (nodeType) {
                ExpressionNodeType.Plus -> {
                    if (!strflag) {
                        d1 = ConvertToDecimal(obj1)
                        d2 = ConvertToDecimal(obj2)
                        return d1 + d2
                    }
                    return StringBuffer(str1 + str2).toString()
                }
                ExpressionNodeType.Subtract -> {
                    d1 = ConvertToDecimal(obj1)
                    d2 = ConvertToDecimal(obj2)
                    return d1 - d2
                }
                ExpressionNodeType.MultiPly -> {
                    d1 = ConvertToDecimal(obj1)
                    d2 = ConvertToDecimal(obj2)
                    return d1 * d2
                }
                ExpressionNodeType.Divide -> {
                    d1 = ConvertToDecimal(obj1)
                    d2 = ConvertToDecimal(obj2)
                    if (d2 == 0.0) throw RuntimeException()
                    return d1 / d2
                }
                ExpressionNodeType.Power -> {
                    d1 = ConvertToDecimal(obj1)
                    d2 = ConvertToDecimal(obj2)
                    return Math.pow(d1, d2)
                }
                ExpressionNodeType.Mod -> {
                    d1 = ConvertToDecimal(obj1)
                    d2 = ConvertToDecimal(obj2)
                    if (d2 == 0.0) throw RuntimeException()
                    return d1 % d2
                }
                ExpressionNodeType.BitwiseAnd -> {
                    d1 = ConvertToDecimal(obj1)
                    d2 = ConvertToDecimal(obj2)
                    return d1.toInt() and d2.toInt()
                }
                ExpressionNodeType.BitwiseOr -> {
                    d1 = ConvertToDecimal(obj1)
                    d2 = ConvertToDecimal(obj2)
                    return d1.toInt() or d2.toInt()
                }
                ExpressionNodeType.And -> {
                    b1 = ConvertToBool(obj1)
                    b2 = ConvertToBool(obj2)
                    return b1 && b2
                }
                ExpressionNodeType.Or -> {
                    b1 = ConvertToBool(obj1)
                    b2 = ConvertToBool(obj2)
                    return b1 || b2
                }
                ExpressionNodeType.Not -> {
                    b1 = ConvertToBool(obj1)
                    return !b1
                }
                ExpressionNodeType.LShift -> {
                    d1 = ConvertToDecimal(obj1)
                    d2 = ConvertToDecimal(obj2)
                    return d1.toLong() shl d2.toInt()
                }
                ExpressionNodeType.RShift -> {
                    d1 = ConvertToDecimal(obj1)
                    d2 = ConvertToDecimal(obj2)
                    return d1.toLong() shr d2.toInt()
                }
                ExpressionNodeType.Like -> {
                    return if (!strflag) {
                        false
                    } else str1.contains(str2)
                }
                ExpressionNodeType.NotLike -> {
                    return if (!strflag) {
                        false
                    } else !str1.contains(str2)
                }
                ExpressionNodeType.StartWith -> {
                    return if (!strflag) {
                        false
                    } else str1.startsWith(str2)
                }
                ExpressionNodeType.EndWith -> {
                    return if (!strflag) {
                        false
                    } else str1.endsWith(str2)
                }
                ExpressionNodeType.Count -> {
                    return ConvertToBool(obj1)
                }
            }


            return 0
        }

        /**
         * 某个值转换为bool值
         *
         * @param value
         * @return
         */
        fun ConvertToBool(value: Any?): Boolean {
            return if (value is Boolean) {
                value
            } else {
                value != null
            }
        }

        /**
         * 将某个值转换为decimal值
         *
         * @param value
         * @return
         */
        fun ConvertToDecimal(value: Any?): Double {
            return if (value is Boolean) {
                if (value) 1.0 else 0.0
            } else {
                value.toString().toDouble()
            }
        }

        /**
         * @param expression 要计算的表达式,如"1+2+3+4"
         * @return 返回计算结果, 如果带有逻辑运算符则返回true/false,否则返回数值
         */
        fun eval(expression: String?): Any? {
            return CalcExpression(parseExpression(expression) as MutableList<ExpressionNode?>)
        }

        /**
         * @param expression 要计算的表达式,如"1+2+3+4"
         * @return 返回计算结果, 如果带有逻辑运算符则返回true/false,否则返回数值
         */
        fun evalThreeOperand(expression: String?): Any? {
            var index = expression!!.indexOf("?")
            if (index > -1) {
                val str = expression.substring(0, index)
                val str2 = expression.substring(index + 1)
                index = str2.indexOf(":")
                return if ((CalcExpression(parseExpression(str) as MutableList<ExpressionNode?>).toString() as Boolean)) {
                    eval(str2.substring(0, index))
                } else eval(str2.substring(index + 1))
            }
            return CalcExpression(parseExpression(expression) as MutableList<ExpressionNode?>)
        }
    }
}
