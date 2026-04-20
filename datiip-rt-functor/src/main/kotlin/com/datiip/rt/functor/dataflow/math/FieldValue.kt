package com.datiip.rt.functor.dataflow.math

import org.apache.flink.types.Row
import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/12/25
 */
class FieldValue : Value<String>, Serializable {

    constructor(index: Int) {
        this.index = index
    }

    constructor(string: String) {
        this.index = -1
        this.value = string
    }

    override fun extractValueFromRow(row: Row): String {
        return if (index == -1) {
            ""
        } else {
            row.getField(index!!) as String
        }
    }

    override fun getStringValue(row: Row): String {
        return this.get(row)
    }
}
