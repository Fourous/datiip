package com.datiip.rt.functor.dataflow.math

import org.apache.flink.types.Row
import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/12/25
 */
abstract class Value<T> : Serializable {
    protected var index: Int? = null
    protected var value: T? = null

    abstract fun extractValueFromRow(row: Row): T

    fun get(row: Row): T {
        if (value == null) {
            this.value = extractValueFromRow(row)
        }
        return this.value!!
    }

    abstract fun getStringValue(row: Row): String
}
