package com.datiip.rt.functor.dataflow.inoutljyj

import org.apache.commons.collections.CollectionUtils
import org.apache.commons.collections.MapUtils
import org.apache.commons.lang3.StringUtils
import org.apache.kafka.common.config.ConfigException
import java.text.SimpleDateFormat

object CheckUtil {
    fun <T> checkNotNull(t: T?): T {
        if (t == null) {
            throw NullPointerException()
        }
        return t
    }

    fun <T> checkEmptyConfig(t: T?): T {
        if (t == null) {
            throw ConfigException("缺少配置")
        }
        return t
    }

    fun <T> checkNotNull(t: T?, msg: String?): T {
        if (t == null) {
            throw NullPointerException(msg)
        }
        return t
    }

    fun <T> checkNotNull(t: T?, defaultValue: T): T {
        return t ?: defaultValue
    }

    fun <T> checkNotNull(t: T?, msg: String?, vararg params: Any?): T {
        if (t == null) {
            throw NullPointerException(String.format(msg!!, *params))
        }
        return t
    }

    fun checkNotEmpty(str: String, msg: String?): String {
        if (StringUtils.isEmpty(str)) {
            throw RuntimeException(msg)
        }
        return str
    }

    fun checkNotEmpty(str: String, msg: String?, vararg params: Any?): String {
        return if (params == null || params.size <= 0) {
            checkNotEmpty(str, msg)
        } else {
            checkNotEmpty(str, String.format(msg!!, *params))
        }
    }

    fun checkNotEmpty(map: Map<*, *>?, msg: String?) {
        if (MapUtils.isEmpty(map)) {
            throw RuntimeException(msg)
        }
    }

    fun <T> checkNotEmpty(t: List<T?>?, msg: String?): List<T?> {
        if (t == null || CollectionUtils.isEmpty(t)) {
            throw RuntimeException(msg)
        }
        return t
    }

    fun <T> checkNotEmpty(set: Set<T?>?, msg: String?): Set<T?> {
        if (set == null || CollectionUtils.isEmpty(set)) {
            throw RuntimeException(msg)
        }
        return set
    }

    fun <T> checkNotEmpty(t: Array<T>?, msg: String?): Array<T> {
        if (t == null || t.size <= 0) {
            throw RuntimeException(msg)
        }
        return t
    }

    fun checkNotTrue(check: Boolean, msg: String?) {
        if (!check) {
            throw RuntimeException(msg)
        }
    }

    fun <T> checkTrue(check: Boolean, value: T, defaultValue: T): T {
        return if (check) {
            value
        } else defaultValue
    }

    fun <T> checkNotTrue(check: Boolean, value: T, defaultValue: T): T {
        return checkTrue(!check, value, defaultValue)
    }

    fun checkNotTrue(check: Boolean, msg: String?, vararg params: Any?) {
        if (params == null || params.size <= 0) {
            checkNotTrue(check, msg)
        } else {
            checkNotTrue(check, String.format(msg!!, *params))
        }
    }

    fun checkTrue(check: Boolean, msg: String?) {
        if (check) {
            throw RuntimeException(msg)
        }
    }

    fun checkTrue(check: Boolean, msg: String?, vararg params: Any?) {
        if (params == null || params.size <= 0) {
            checkTrue(check, msg)
        } else {
            checkTrue(check, String.format(msg!!, *params))
        }
    }

    fun checkDateFormat(dateStr: String?, format: String?): String? {
        val sdf = SimpleDateFormat(format)
        try {
            sdf.parse(dateStr)
        } catch (e: Exception) {
            throw RuntimeException(String.format("日期格式错误（%s）:%s", format, dateStr), e)
        }
        return dateStr
    }

    fun checkIndex(idx: Int, length: Int): Int {
        if (!isValidIndex(idx, length)) {
            throw IndexOutOfBoundsException("无效索引")
        }
        return idx
    }

    fun isValidIndex(idx: Int, length: Int): Boolean {
        return if (idx < 0 || idx >= length) {
            false
        } else true
    }
}
