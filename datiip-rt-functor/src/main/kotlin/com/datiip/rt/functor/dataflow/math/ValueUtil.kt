package com.datiip.rt.functor.dataflow.math

import java.math.BigDecimal
import java.text.SimpleDateFormat
import java.util.Date

/**
 * created by Xiao Zeng on 2020/12/31
 */
object ValueUtil {

    private val sdf = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")

    fun isDate(value: Any): Boolean {
        return when (value) {
            is Date -> true
            is String -> {
                var flag = false
                // 十位、十三位时间戳
                if ((value.length == 10 || value.length == 13) && value.filter { Character.isDigit(it) }.length == value.length) {
                    flag = true
                } else {
                    try {
                        sdf.parse(value)
                        flag = true
                    } catch (e: Exception) {

                    }
                }
                flag
            }
            else -> false
        }
    }

    fun isNumber(value: Any): Boolean {
        return when (value) {
            is Number -> true
            is String -> {
                if (value.isEmpty()) {
                    false
                } else {
                    val partNumberString: String = if (value[0] == '-') {
                        value.substring(1)
                    } else {
                        value
                    }
                    if (partNumberString.contains("E")) {
                        val split = partNumberString.split("E")
                        split.size == 2 && isDoubleString(split[0]) && isDoubleString(split[1])
                    } else {
                        var flag = true
                        var dotCount = 0
                        for (index in partNumberString.indices) {
                            val c = value[index]
                            if (!Character.isDigit(c) && c != '.') {
                                flag = false
                            }
                            if ('.' == c) {
                                dotCount++
                                if (dotCount > 1) {
                                    flag = false
                                }
                            }
                        }
                        flag
                    }
                }
            }
            else -> false
        }
    }

    private fun isDoubleString(value: String): Boolean {
        if (value.isEmpty()) return false
        var flag = true
        var dotCount = 0
        for (index in value.indices) {
            val c = value[index]
            if (!Character.isDigit(c) && c != '.') {
                flag = false
            }
            if ('.' == c) {
                dotCount++
                if (dotCount > 1) {
                    flag = false
                }
            }
        }
        return flag
    }

    fun toNumber(value: Any): Number {
        return when (value) {
            is Number -> value.toDouble()
            is String -> {
                if (value.contains("E")) {
                    val split = value.split("E")
                    if (split.size == 2 && isDoubleString(split[0]) && isDoubleString(split[1])) {
                        BigDecimal(value)
                    } else {
                        throw IllegalArgumentException("unknown value format, can not parse to BigDecimal.")
                    }
                } else {
                    value.toDouble()
                }
            }
            else -> throw IllegalArgumentException("unknown value type ${value.javaClass}, can not transform to Number.")
        }
    }

    fun toDate(value: Any): Date {
        return when (value) {
            is Date -> value
            is String -> {
                // 十位、十三位时间戳
                if ((value.length == 10 || value.length == 13) && value.filter { Character.isDigit(it) }.length == value.length) {
                    Date(value.toLong())
                } else {
                    try {
                        sdf.parse(value)
                    } catch (e: Exception) {
                        throw IllegalArgumentException("error date format string $value, can not parse to Date.")
                    }
                }
            }
            else -> throw IllegalArgumentException("unknown value type ${value.javaClass}, can not transform to Date.")
        }
    }
}
