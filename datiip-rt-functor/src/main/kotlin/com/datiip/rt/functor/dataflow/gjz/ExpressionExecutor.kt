package com.datiip.rt.functor.dataflow.gjz

import com.datiip.rt.functor.dataflow.gjz.ExpressionToken.ETokenType
import org.apache.commons.lang3.StringUtils
import java.util.ArrayList
import java.util.HashMap
import java.util.Stack


class ExpressionExecutor {
    @Throws(ExpressionException::class)
    fun execute(expTokens: List<ExpressionToken>?, wordMap: HashMap<String, Boolean>?): Any? {
        if (expTokens == null || expTokens.isEmpty()) {
            throw ExpressionException("无法执行空的逆波兰式队列")
        }
        val stack = Stack<ExpressionToken>()
        for (i in expTokens.indices) {
            val token = expTokens[i]
            when (token.tokenType) {
                ETokenType.ETOKEN_TYPE_CONSTANT -> stack.push(token)
                ETokenType.ETOKEN_TYPE_KEYWORD -> stack.push(token)
                ETokenType.ETOKEN_TYPE_OPERATOR -> {
                    //这里应该改为由操作符来决定要获取几个操作数，并执行计算
                    var x1: Boolean
                    var x2: Boolean
                    val token2: ExpressionToken = stack.pop()
                    val token1: ExpressionToken = stack.pop()
                    x1 = if (token1.tokenType === ETokenType.ETOKEN_TYPE_KEYWORD) wordMap?.get(token1.tokenText)!! else token1.constant
                    x2 = if (token2.tokenType === ETokenType.ETOKEN_TYPE_KEYWORD) wordMap?.get(token2.tokenText)!! else token2.constant
                    val op = token.operator
                    var tmpToken: ExpressionToken?
                    tmpToken = when (op) {
                        Operator.AND -> ExpressionToken.createConstantToken(x1 && x2)
                        Operator.OR -> ExpressionToken.createConstantToken(x1 || x2)
                        Operator.NOT -> ExpressionToken.createConstantToken(x1 && !x2)
                        Operator.NEAR -> throw ExpressionException("未知的操作运算符:$op")//暂不支持
                        else -> throw ExpressionException("未知的操作运算符:" + op.toString())
                    }
                    if (tmpToken != null) stack.push(tmpToken)
                }
                ETokenType.ETOKEN_TYPE_SPLITOR -> {
                    stack.push(token)
                }
                else -> throw ExpressionException("表达式类型异常:" + token.tokenType.toString())
            }
        }
        val res: Boolean
        res = if (stack.size === 1) {
            val token: ExpressionToken = stack.pop()
            when {
                token.tokenType === ETokenType.ETOKEN_TYPE_CONSTANT -> {
                    token.constant
                }
                token.tokenType === ETokenType.ETOKEN_TYPE_KEYWORD -> {
                    wordMap?.get(token.tokenText)!!
                }
                else -> {
                    throw IllegalStateException("表达式格式不能被执行:")
                }
            }
        } else {
            val errorBuffer = StringBuffer()
            while (!stack.empty()) {
                val onTop: ExpressionToken = stack.pop()
                errorBuffer.append("\t").append(onTop.toString())
            }
            return false
        }
        return res
    }

    /**
     * 将正常表达式词元序列，转换成逆波兰式序列
     * 同时检查表达式语法
     *
     * @param expTokens
     * @return
     */
    @Throws(ExpressionException::class)
    fun compile(expTokens: List<ExpressionToken>): List<ExpressionToken> {
        val list: MutableList<ExpressionToken> = ArrayList() //逆波兰式序列
        val stack = Stack<ExpressionToken>() // 放操作符
        for (i in expTokens.indices) {
            val token = expTokens[i]
            when (token.tokenType) {
                ETokenType.ETOKEN_TYPE_CONSTANT -> list.add(token)
                ETokenType.ETOKEN_TYPE_KEYWORD -> list.add(token)
                ETokenType.ETOKEN_TYPE_OPERATOR -> if (stack.empty()) stack.push(token) else {
                    var doPeek = true
                    while (!stack.empty() && doPeek) {
                        val onTopOp = stack.peek()
                        //如果栈顶元素是函数,直接将操作符压入栈
                        if (ETokenType.ETOKEN_TYPE_FUNCTION === onTopOp.tokenType) {
                            stack.push(token)
                            doPeek = false
                        } else if (ETokenType.ETOKEN_TYPE_SPLITOR === onTopOp.tokenType
                            && "(" == onTopOp.tokenText) {
                            //如果栈顶元素是(,直接将操作符压入栈
                            stack.push(token)
                            doPeek = false
                        } else if (ETokenType.ETOKEN_TYPE_OPERATOR === onTopOp.tokenType) {
                            //如果栈顶元素是操作符
                            if (token.operator!!.priority > onTopOp.operator!!.priority) {
                                //当前操作符的优先级 > 栈顶操作符的优先级 ，则将当前操作符入站
                                stack.push(token)
                                doPeek = false
                            } else {
                                //当前操作符的优先级 <= 栈顶操作符的优先级，则将栈顶的操作符弹出
                                stack.pop()
                                list.add(onTopOp)
                            }
                        }
                    }
                    //当前操作符的优先级 <= 栈内所有的操作符优先级
                    if (doPeek && stack.empty()) {
                        stack.push(token)
                    }
                }
                ETokenType.ETOKEN_TYPE_FUNCTION -> {
                }
                ETokenType.ETOKEN_TYPE_SPLITOR -> if ("(" == token.tokenText) {
                    stack.push(token) //将"("压入操作符栈
                } else if (")" == token.tokenText) {
                    var doPop = true
                    while (doPop && !stack.empty()) {
                        val onTopOp = stack.pop() // 从操作符栈顶弹出操作符或者函数，
                        when {
                            ETokenType.ETOKEN_TYPE_OPERATOR === onTopOp.tokenType -> {
                                list.add(onTopOp)
                            }
                            ETokenType.ETOKEN_TYPE_FUNCTION === onTopOp.tokenType -> {
                                list.add(token) //添加")"到逆波兰式中
                                list.add(onTopOp) //将函数加入逆波兰式
                            }
                            "(" == onTopOp.tokenText -> {
                                doPop = false // 如果遇到"(", 则操作结束
                            }
                        }
                    }
                    if (doPop && stack.empty()) {
                        throw ExpressionException("在读入\")\"时，操作栈中找不到对应的\"(\" ", token.tokenText
                            , token.startPosition)
                    }
                }
                else -> throw ExpressionException("未知类型的表达式:$token")
            }
        }
        //将操作栈内剩余的操作符逐一弹出，并压入逆波兰式队列
        while (!stack.empty()) {
            val onTopOp = stack.pop()
            when {
                ETokenType.ETOKEN_TYPE_OPERATOR === onTopOp.tokenType -> {
                    //校验成功,将操作符加入逆波兰式
                    list.add(onTopOp)
                }
                ETokenType.ETOKEN_TYPE_FUNCTION === onTopOp.tokenType -> {
                    //如果剩余是函数，则函数缺少右括号")"
                    throw ExpressionException("函数" + onTopOp.tokenText.toString() + "缺少\")\"", onTopOp.tokenText
                        , onTopOp.startPosition)
                }
                "(" == onTopOp.tokenText -> {
                    //剩下的就只有“(”了，则说明表达式的算式缺少右括号")"
                    throw ExpressionException("左括号\"(\"缺少配套的右括号\")\"", onTopOp.tokenText
                        , onTopOp.startPosition)
                }
            }
        }
        return list
    }

    /**
     * 对表达式进行语法分析，将其转换成Token对象队列
     *
     * @param expStr
     * @return
     */

    @Throws(ExpressionException::class)
    fun analyze(expStr: String): List<ExpressionToken> {
        val list: MutableList<ExpressionToken> = ArrayList()
        val parenthesis = Stack<String>() //匹配圆括号的栈
        val sb = StringBuffer(expStr)
        val keyword = StringBuffer()
        var pos = 0
        var ch: Char
        var tmp: String
        loop@ while (pos < expStr.length) {
            ch = sb[pos]
            var token: ExpressionToken? = null
            when (ch) {
                '(' -> {
                    token = ExpressionToken.createSplitorToken("(")
                    parenthesis.push("(")
                }
                ')' -> {
                    token = ExpressionToken.createSplitorToken(")")
                    if (parenthesis.isEmpty() || parenthesis.peek() != "(") {
                        throw ExpressionException("括号匹配出错")
                    } else {
                        parenthesis.pop()
                    }
                }
                'a', 'A' -> {
                    if (sb.length < pos + 4) {
                        break@loop
                    }
                    tmp = sb.substring(pos, pos + 4)
                    if ("and".equals(tmp.trim { it <= ' ' }, ignoreCase = true)) {
                        token = ExpressionToken.createOperatorToken(Operator.AND)
                        pos += 2
                    }
                }
                'o', 'O' -> {
                    if (sb.length < pos + 3) {
                        break@loop
                    }
                    tmp = sb.substring(pos, pos + 3)
                    if ("or".equals(tmp.trim { it <= ' ' }, ignoreCase = true)) {
                        token = ExpressionToken.createOperatorToken(Operator.OR)
                        pos += 1
                    }
                }
                'n', 'N' -> {
                    if (sb.length < pos + 3) {
                        break@loop
                    }
                    tmp = sb.substring(pos, pos + 3)
                    if ("not".equals(tmp, ignoreCase = true)) {
                        token = ExpressionToken.createOperatorToken(Operator.NOT)
                        pos += 2
                    }
                }
                'F', 'f' -> {
                    if (sb.length < pos + 5) {
                        break@loop
                    }
                    tmp = sb.substring(pos, pos + 5)
                    if ("false".equals(tmp, ignoreCase = true)) {
                        token = ExpressionToken.createConstantToken(false)
                        pos += 4
                    }
                }
                'T', 't' -> {
                    if (sb.length < pos + 3) {
                        break@loop
                    }
                    tmp = sb.substring(pos, pos + 3)
                    if ("true".equals(tmp, ignoreCase = true)) {
                        token = ExpressionToken.createConstantToken(true)
                        pos += 3
                    }
                }
                else -> {
                }
            }
            pos++
            if (token != null) {
                this.addKeywordToken(list, keyword)
                list.add(token)
            } else {
                keyword.append(ch)
            }
        }
        this.addKeywordToken(list, keyword)
        return list
    }

    private fun addKeywordToken(tokenList: MutableList<ExpressionToken>, keyword: StringBuffer) {
        if (keyword.isNotEmpty()) {
            val word: String = StringUtils.trim(keyword.toString())
            if (!StringUtils.isEmpty(word)) {
                keyword.delete(0, keyword.length)
                val keywordToken = ExpressionToken.createKeywordToken(word)
                tokenList.add(keywordToken)
            }
        }
    }
}
