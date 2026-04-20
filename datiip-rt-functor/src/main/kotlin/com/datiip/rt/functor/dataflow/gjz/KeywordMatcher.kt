package com.datiip.rt.functor.dataflow.gjz

interface KeywordMatcher {
    fun isValid(): Boolean

    fun getExpression(): String

    fun getMatchedWords(): String

    fun getTokenList(): List<ExpressionToken>

    fun matches(content: String): Boolean
}
