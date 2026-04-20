package com.datiip.rt.functor.dataflow.math

import org.apache.flink.types.Row
import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/12/25
 */
class MinusOperator : Operator, Serializable {
    override fun calculate(left: Value<*>, right: Value<*>, row: Row): Value<*> {
        val leftValue = left.get(row)!!
        val rightValue = right.get(row)!!
        return if (ValueUtil.isNumber(leftValue) && ValueUtil.isNumber(rightValue)) {
            val number1 = if (leftValue is Number) leftValue else (leftValue as String).toDouble()
            val number2 = if (rightValue is Number) rightValue else (rightValue as String).toDouble()
            NumberValue(number1.toDouble() - number2.toDouble())
        } else if (ValueUtil.isDate(leftValue) && ValueUtil.isDate(rightValue)) {
            val date1 = ValueUtil.toDate(leftValue)
            val date2 = ValueUtil.toDate(rightValue)
            NumberValue(date1.time - date2.time)
        } else {
            FieldValue(left.getStringValue(row).replace(right.getStringValue(row), ""))
        }
    }
}
