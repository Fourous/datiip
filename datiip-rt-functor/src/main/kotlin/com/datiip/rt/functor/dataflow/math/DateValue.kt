package com.datiip.rt.functor.dataflow.math

import org.apache.flink.types.Row
import java.io.Serializable
import java.text.SimpleDateFormat
import java.time.LocalDateTime
import java.time.ZoneId
import java.util.Date

/**
 * created by Xiao Zeng on 2020/12/25
 */
class DateValue : Value<Date>, Serializable {

    private var format: String

    private val sdf: SimpleDateFormat

    constructor(index: Int, format: String) {
        this.index = index
        this.format = format
        this.sdf = SimpleDateFormat(format)
    }

    override fun extractValueFromRow(row: Row): Date {
        return try {
            val dateStr = row.getField(index!!) as String
            val digitString = dateStr.filter { Character.isDigit(it) }
            if (digitString.length == dateStr.length) {
                Date(dateStr.toLong())
            } else {
                sdf.parse(dateStr)
            }
        } catch (e: Exception) {
            e.printStackTrace()
            Date.from(LocalDateTime.MIN.atZone(ZoneId.systemDefault()).toInstant())
        }
    }

    override fun getStringValue(row: Row): String {
        if (this.value == null) {
            this.value = extractValueFromRow(row)
        }
        return sdf.format(this.value)
    }
}
