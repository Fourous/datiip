package com.datiip.rt.functor.dataflow.gjz

import com.alibaba.druid.util.StringUtils

class ExpressionToken {
    //词元的语法类型
    enum class ETokenType {
        //常量：true|false
        ETOKEN_TYPE_CONSTANT,
        //关键字
        ETOKEN_TYPE_KEYWORD,
        //操作符
        ETOKEN_TYPE_OPERATOR,
        //函数
        ETOKEN_TYPE_FUNCTION,
        //分隔符
        ETOKEN_TYPE_SPLITOR
    }

    /**
     * 获取Token的词元类型
     *
     * @return
     */
    //Token的词元类型：关键字，操作符，分割符
    var tokenType: ETokenType? = null

    /**
     * 获取Token的常量描述
     *
     * @return
     */
    //当TokenType = ETOKEN_TYPE_CONSTANT 时,constant存储常量描述
    var constant = false
    /**
     * 获取Token的分隔符类型值
     *
     * @return
     */
    //当TokenType = ETOKEN_TYPE_OPERATOR 时, operator存储操做符描述
    var operator: Operator? = null

    //存储字符描述
    var tokenText: String? = ""

    //词元在表达式中的起始位置
    var startPosition = -1

    override fun toString(): String {
        return tokenText!!
    }

    companion object {
        fun createConstantToken(value: Boolean): ExpressionToken {
            val instance = ExpressionToken()
            instance.constant = value
            instance.tokenText = value.toString()
            instance.tokenType = ETokenType.ETOKEN_TYPE_CONSTANT
            return instance
        }

        fun createKeywordToken(word: String?): ExpressionToken {
            if (StringUtils.isEmpty(word)) {
                throw IllegalArgumentException("非法参数异常：常量为null")
            }
            val instance = ExpressionToken()
            instance.tokenText = word
            instance.tokenType = ETokenType.ETOKEN_TYPE_KEYWORD
            return instance
        }

        fun createFunctionToken(functionName: String?): ExpressionToken {
            if (functionName == null) {
                throw IllegalArgumentException("非法参数：函数名称为空")
            }
            val instance = ExpressionToken()
            instance.tokenText = functionName
            instance.tokenType = ETokenType.ETOKEN_TYPE_FUNCTION
            return instance
        }

        fun createOperatorToken(operator: Operator?): ExpressionToken {
            if (operator == null) {
                throw IllegalArgumentException("非法参数：操作符为空")
            }
            val instance = ExpressionToken()
            instance.operator = operator
            instance.tokenText = operator.token
            instance.tokenType = ETokenType.ETOKEN_TYPE_OPERATOR
            return instance
        }

        fun createSplitorToken(splitorText: String?): ExpressionToken {
            if (splitorText == null) {
                throw IllegalArgumentException("非法参数：分隔符为空")
            }
            val instance = ExpressionToken()
            instance.tokenText = splitorText
            instance.tokenType = ETokenType.ETOKEN_TYPE_SPLITOR
            return instance
        }
    }
}

