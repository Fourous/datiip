package com.datiip.rt.functor.scalar.date

import org.apache.flink.util.Preconditions
import java.util.Date

/**
 * 13位时间戳解析器
 *
 * created by Xiao Zeng on 2020/7/28
 */
class Timestamp13Parser : DateParser {
    override fun parse(date: Any, dateType: Class<*>, dateFormat: String?): Date {
        Preconditions.checkArgument(date.javaClass == dateType, "date value is not complicated with date type.")
        return when (dateType) {
            Long::class.java, Long::class.javaObjectType -> {
                Date(date as Long)
            }
            String::class.java -> {
                Date((date as String).toLong())
            }
            else -> throw IllegalArgumentException("unknown date type $dateType, only support Long/String type.")
        }
    }
}
