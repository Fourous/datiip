package com.datiip.rt.functor.scalar.date

import org.apache.flink.util.Preconditions
import java.text.SimpleDateFormat
import java.util.Date

/**
 * SimpleDateFormat格式解析器
 *
 * created by Xiao Zeng on 2020/7/28
 */
class JavaDateFormatParser : DateParser {

    override fun parse(date: Any, dateType: Class<*>, dateFormat: String?): Date {
        Preconditions.checkArgument(date.javaClass == dateType, "date value is not complicated with date type.")
        Preconditions.checkArgument(!dateFormat.isNullOrBlank(), "date format is not allowed be null.")
        return when(dateType) {
            String::class.java -> {
                SimpleDateFormat(dateFormat!!).parse(date as String)
            }
            else ->  throw IllegalArgumentException("unknown date type $dateType, only support String type.")
        }
    }
}
