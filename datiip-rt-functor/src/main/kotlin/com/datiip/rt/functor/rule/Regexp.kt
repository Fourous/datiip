/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.rule

import com.datiip.rt.Expression.ExpressionEvaluator
import com.datiip.rt.Expression.ExpressionNode
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import java.io.Serializable

/**
 * 数据以...开始
 *
 * created by YuKang Hu on 2020/9/1
 */
class Regexp(incolumns: List<Int>, properties: Map<String, Any>) : RuleFunctor, Serializable {

    private val logger = LoggerFactory.getLogger(Regexp::class.java)

    val inIndex: Int = incolumns[0]
    val value: String = properties["value"] as String

    override fun invoke(row: Row): Boolean {
        val str = row.getField(inIndex) as String?
        logger.info("Regexp-invoke-str-${str}")
        logger.info("Regexp-invoke-value-${value}")
        if (str.isNullOrBlank()) return false
        return ExpressionEvaluator.CalcExpression(
            ExpressionEvaluator.parseExpression(value, str) as MutableList<ExpressionNode>,
            str
        ) as Boolean
    }
}
