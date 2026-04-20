package com.datiip.rt.Expression

import com.alibaba.druid.util.StringUtils

/**
 * 存储表达式运算符或操作数的各个节点的类
 */
class ExpressionNode(var value: String?) {
    var type: ExpressionNodeType
    var pri: Int
    var count: Int = 0
    lateinit var unitaryNode: ExpressionNode
    var numeric: Any? = null
        set(value) {
            if (value != null) {
                field = value
                this.value = value.toString()
            }
        }
        get() {
            if (field == null) {
                if (type === ExpressionNodeType.String || type === ExpressionNodeType.Date) {
                    return value
                }
                if (type !== ExpressionNodeType.Numeric) {
                    return 0
                }
                var num: Double? = value?.toDouble()
                if (unitaryNode != null && unitaryNode.type === ExpressionNodeType.Subtract) {
                    num = 0 - num!!
                }
                numeric = num
            }
            return field
        }

//    constructor(value: String?){
//        this.value = value
//        this.type = parseNodeType(value)
//        this.pri = getNodeTypePRI(type)
//        this.numeric = null
//    }

    init {
        this.value = value
        this.type = parseNodeType(value)
        this.pri = getNodeTypePRI(type)
        this.numeric = null
        if (value != null && value!!.startsWith("COUNT")) {
            this.count = value!!.split("COUNT")[1].toInt()
        }
    }


    /**
     * 解析节点类型
     *
     * @param value
     * @return
     */
    private fun parseNodeType(value: String?): ExpressionNodeType {
        if (StringUtils.isEmpty(value)) {
            return ExpressionNodeType.Unknown
        }
        when (value) {
            "+" -> return ExpressionNodeType.Plus
            "-" -> return ExpressionNodeType.Subtract
            "*" -> return ExpressionNodeType.MultiPly
            "/" -> return ExpressionNodeType.Divide
            "%" -> return ExpressionNodeType.Mod
            "^" -> return ExpressionNodeType.Power
            "(" -> return ExpressionNodeType.LParentheses
            ")" -> return ExpressionNodeType.RParentheses
            "&&", "<并且>", "并且", "And" -> return ExpressionNodeType.And
            "||", "<或者>", "或者", "Or" -> return ExpressionNodeType.Or
            "&" -> return ExpressionNodeType.BitwiseAnd
            "|" -> return ExpressionNodeType.BitwiseOr
            "!" -> return ExpressionNodeType.Not
            "==", "=" -> return ExpressionNodeType.Equal
            "!=", "<>", "≠" -> return ExpressionNodeType.Unequal
            ">" -> return ExpressionNodeType.GT
            "<" -> return ExpressionNodeType.LT
            ">=", "≥" -> return ExpressionNodeType.GTOrEqual
            "<=", "≤" -> return ExpressionNodeType.LTOrEqual
            "<<" -> return ExpressionNodeType.LShift
            ">>" -> return ExpressionNodeType.RShift
            "@", "<包含>", "包含" -> return ExpressionNodeType.Like
            "!@", "<不包含>", "不包含" -> return ExpressionNodeType.NotLike
            "!!$" -> return ExpressionNodeType.StartWith
            "!!@" -> return ExpressionNodeType.EndWith

        }
        //        if (isNumerics(value)) {
//            return ExpressionNodeType.Numeric;
//        }
//        if (isDatetime(value)) {
//            return ExpressionNodeType.Date;
//        }
//        if (value.contains("\"")) {
//            return ExpressionNodeType.String;
//        }
        if(value!!.contains(".*") || value!!.contains('|')) return ExpressionNodeType.Regexp
        if (value!!.startsWith("COUNT")) return ExpressionNodeType.Count
        if (value=="true"||value=="false") return ExpressionNodeType.Bool
        return ExpressionNodeType.String
    }

    /**
     * 获取各节点类型的优先级
     *
     * @param nodeType
     * @return
     */
    private fun getNodeTypePRI(nodeType: ExpressionNodeType): Int {
        return when (nodeType) {
            ExpressionNodeType.LParentheses, ExpressionNodeType.RParentheses -> 9
            ExpressionNodeType.Not -> 8
            ExpressionNodeType.Mod -> 7
            ExpressionNodeType.MultiPly, ExpressionNodeType.Divide, ExpressionNodeType.Power -> 6
            ExpressionNodeType.Plus, ExpressionNodeType.Subtract -> 5
            ExpressionNodeType.LShift, ExpressionNodeType.RShift -> 4
            ExpressionNodeType.BitwiseAnd, ExpressionNodeType.BitwiseOr -> 3
            ExpressionNodeType.Equal, ExpressionNodeType.Unequal, ExpressionNodeType.GT, ExpressionNodeType.LT, ExpressionNodeType.GTOrEqual, ExpressionNodeType.LTOrEqual, ExpressionNodeType.Like, ExpressionNodeType.NotLike, ExpressionNodeType.StartWith, ExpressionNodeType.EndWith -> 2
            ExpressionNodeType.And, ExpressionNodeType.Or -> 1
            else -> 0
        }
    }

    /**
     * 判断是否为数值
     *
     * @param op
     * @return
     */
    fun isNumerics(op: String): Boolean {
        return op.matches("^[+-]?(0|[1-9]d*|[1-9]d*.d+|0.d+)".toRegex())
    }

    /**
     * 判断某个字符后是否需要更多的操作符
     *
     * @param c
     * @return
     */
    fun needMoreOperator(c: Char): Boolean {
        when (c) {
            '&', '|', '=', '!', '>', '<', '.', '*','_' -> return true
        }
        // //数字则需要更多
        return Character.isLetterOrDigit(c)
    }

    /**
     * 判断两个字符是否是同一类
     *
     * @param c1
     * @param c2
     * @return
     */
    fun IsCongener(c1: Char, c2: Char): Boolean {
        if (c1 == '(' || c2 == '(') {
            return false
        }
        if (c1 == ')' || c2 == ')') {
            return false
        }
        if (c1 == '"' || c2 == '"') {
            return false
        }
        if (c1 == '*' && c2 == '.') {
            return true
        }
        if (Character.isLetterOrDigit(c1) && c2 == '*') {
            return true
        }
        if (Character.isLetterOrDigit(c2) && c1 == '_') {
            return true
        }
        if (Character.isLetterOrDigit(c1) && c2 == '_') {
            return true
        }
        return if (Character.isLetterOrDigit(c1) || c1 == '.') {
            // c1为数字,则c2也为数字
            Character.isLetterOrDigit(c2) || c2 == '.'
        } else !Character.isLetterOrDigit(c2) && c2 != '.'
    }

    /**
     * 判断某个字符是否是空白字符
     *
     * @param c
     * @return
     */
    fun IsWhileSpace(c: Char): Boolean {
        return c == ' ' || c == '\t'
    }

    companion object {
        /**
         * 判断是否为日期
         *
         * @param op
         * @return
         */
        fun isDatetime(op: String): Boolean {
            var op = op
            op = op.replace("\"", "").trim { it <= ' ' }
            return op.matches("d{4}-d{2}-d{2}(sd{2}:d{2}:d{2})?".toRegex())
        }

        /**
         * 判断是否是一元操作符节点
         *
         * @param nodeType
         * @return
         */
        fun IsUnitaryNode(nodeType: ExpressionNodeType): Boolean {
            return nodeType == ExpressionNodeType.Plus || nodeType == ExpressionNodeType.Subtract
        }
    }

}
