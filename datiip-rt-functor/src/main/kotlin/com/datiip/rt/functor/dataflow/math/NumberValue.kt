package com.datiip.rt.functor.dataflow.math

import org.apache.flink.types.Row
import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/12/25
 */
class NumberValue : Value<Number>, Serializable {

    constructor(number: Number) {
        this.index = -1
        this.value = number
    }

    override fun extractValueFromRow(row: Row): Number {
        return value!!
    }

    override fun getStringValue(row: Row): String {
        return this.get(row).toString()
    }
}
