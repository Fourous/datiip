package com.datiip.rt.functor.dataflow.gjz

import org.slf4j.LoggerFactory
import java.util.ArrayList
import kotlin.collections.set


class KeywordMatcherImpl(expStr: String) : KeywordMatcher {

    private val logger = LoggerFactory.getLogger(KeywordMatcherImpl::class.java)
    private var expression: String = ""
    private var valid = true
    private var tokenList: List<ExpressionToken> = listOf()
    private var wordMatchMap: HashMap<String, Boolean>? = null
    private var executor: ExpressionExecutor? = null
    private var matchedWords = "" //中标关键字（逗号分隔）


    override fun isValid(): Boolean {
        return valid
    }

    override fun getExpression(): String {
        return expression
    }

    override fun getMatchedWords(): String {
        //当存在匹配的关键字时需要去掉字符串首的逗号
        if (matchedWords.isNotEmpty()) {
            matchedWords = matchedWords.replaceFirst(",", "")
        }
        return matchedWords
    }

    override fun getTokenList(): List<ExpressionToken> {
        return tokenList
    }

    override fun matches(content: String): Boolean {
        matchedWords = ""
        val iterator: Iterator<MutableMap.MutableEntry<String, Boolean>> = wordMatchMap!!.entries.iterator()
        while (iterator.hasNext()) {
            val entry = iterator.next()
            val value = content.contains(entry.key)
            entry.setValue(value)
            //当前关键字为匹配关键字
            if (value) {
                matchedWords += "," + entry.key
            }
        }
        var res = false
        try {
            res = (executor!!.execute(tokenList, wordMatchMap) as Boolean)
        } catch (e: Exception) {
            logger.error("解析错误：", e)
        }
        return res
    }

    init {
        expression = expStr
        wordMatchMap = HashMap()
        executor = ExpressionExecutor()
        try {
            if (expStr.startsWith("url:")) {
                val list: MutableList<ExpressionToken> = ArrayList()
                val exp = ExpressionToken.createKeywordToken(expStr.substring(4))
                list.add(exp)
                tokenList = list
                expression = expStr.substring(4)
            } else {
                tokenList = executor!!.analyze(expStr)
            }
            for (i in tokenList.indices) {
                val token = tokenList[i]
                if (token.tokenType === ExpressionToken.ETokenType.ETOKEN_TYPE_KEYWORD) wordMatchMap!![token.tokenText!!] = false
            }
            tokenList = executor!!.compile(tokenList)
        } catch (e: ExpressionException) {
            e.printStackTrace()
            valid = false
        }
    }
}
