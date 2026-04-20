package com.datiip.rt.functor.dataflow.inoutljyj

import org.apache.commons.lang3.StringUtils
import java.util.ArrayList
import java.util.HashMap
import java.util.HashSet
import java.util.LinkedList

object StrUtils {
    const val EMPTY = ""
    fun equalsIgnoreCase(str1: String?, str2: String?): Boolean {
        return str1?.equals(str2, ignoreCase = true) ?: (str2 == null)
    }

    fun isNullOrEmpty(string: String?): Boolean {
        return string == null || string.length == 0
    }

    /**
     * 转换Object为字符串
     *
     * @param obj
     * @return
     */
    fun toStr(obj: Any): String {
        return obj.toString()
    }

    /**
     * 判断是否有内容
     *
     * @param str
     * @return
     */
    fun hasText(str: String?): Boolean {
        var ret = false
        if (str != null && "" != str && !"null".equals(str, ignoreCase = true)) {
            ret = true
        }
        return ret
    }

    /**
     * 判断是否所有传入String都有内容
     *
     * @param strs
     * @return
     */
    fun allHasText(vararg strs: String?): Boolean {
        if (strs == null || strs.size == 0) {
            return false
        }
        for (s in strs) {
            if (!hasText(s)) {
                return false
            }
        }
        return true
    }

    /**
     * 判断是否为空
     *
     * @param str
     * @return
     */
    fun isEmpty(str: String?): Boolean {
        var ret = true
        if (str != null && "" != str) {
            ret = false
        }
        return ret
    }

    /**
     * 多个字符串都为空则返回true，否则返回false
     *
     * @param strs
     * @return
     */
    fun isEmpty4And(vararg strs: String?): Boolean {
        var ret = true
        for (str in strs) {
            if (!isEmpty(str)) {
                ret = false
                break
            }
        }
        return ret
    }

    /**
     * 多个字符串有一个为空则返回true，否则返回false
     *
     * @param strs
     * @return
     */
    fun isEmpty4Or(vararg strs: String?): Boolean {
        var ret = false
        for (str in strs) {
            if (isEmpty(str)) {
                ret = true
                break
            }
        }
        return ret
    }

    /**
     * null字符串转换成""，如果不为null则返回原值
     *
     * @param value
     * @return
     */
    fun nullToEmpty(value: String?): String? {
        return if (isEmpty(value)) {
            ""
        } else value
    }

    /**
     * 判断两个字符串是否相等
     *
     * @param str1
     * @param str2
     * @return
     */
    fun isEquals(str1: String?, str2: String?): Boolean {
        if (str1 == null && str2 == null) return true
        if (str1 == null && str2 != null) return false
        return if (str1 == str2) true else false
    }

    /**
     * 连接字符串，使用分隔符将字符串连接在一起
     *
     * @param separator 分隔符
     * @param strs      字符串数组
     * @return
     */
    fun combineStr(separator: String?, vararg strs: Any): String {
        if (separator == null || strs == null || strs.size == 0) {
            return ""
        }
        if (strs.size == 1) {
            return strs[0].toString()
        }
        val sepStr = StringBuilder()
        sepStr.append(strs[0])
        var i = 1
        val len = strs.size
        while (i < len) {
            sepStr.append(separator).append(strs[i])
            i++
        }
        return sepStr.toString()
    }

    fun combineStr(separator: String?, strs: List<*>?): String {
        if (separator == null || strs == null || strs.size == 0) {
            return ""
        }
        if (strs.size == 1) {
            return strs[0].toString()
        }
        val sepStr = StringBuilder()
        sepStr.append(strs[0])
        var i = 1
        val len = strs.size
        while (i < len) {
            sepStr.append(separator).append(strs[i])
            i++
        }
        return sepStr.toString()
    }

    /**
     * 将对象转换为long值
     *
     * @param num
     * @return
     */
    fun parseLong(num: Any): Long {
        val numStr = num.toString()
        return numStr.toLong()
    }

    fun getInt(o: Any): Int {
        return if (o is Long) {
            o.toInt()
        } else if (o is Int) {
            o
        } else if (o is Short) {
            o.toInt()
        } else if (o is String) {
            o.toInt()
        } else {
            throw IllegalArgumentException("Don't know how to convert " + o
                + " to int")
        }
    }

    fun getInt(o: Any?, defaultValue: Int): Int {
        if (null == o) {
            return defaultValue
        }
        return if (o is Long) {
            o.toInt()
        } else if (o is Int) {
            o
        } else if (o is Short) {
            o.toInt()
        } else if (o is String) {
            o.toInt()
        } else {
            throw IllegalArgumentException("Don't know how to convert $o to int")
        }
    }

    fun splitToList(input: String, splitChar: String?): List<String> {
        val list: MutableList<String> = ArrayList()
        val arr = input.split(splitChar!!).dropLastWhile { it.isEmpty() }.toTypedArray()
        for (i in arr.indices) {
            list.add(arr[i])
        }
        return list
    }

    /**
     * 转换成list<Object>
     *
     * @param input
     * @param splitChar
     * @return
    </Object> */
    fun splitToListObj(input: String, splitChar: String?): List<Any> {
        val list: MutableList<Any> = ArrayList()
        val arr = input.split(splitChar!!).dropLastWhile { it.isEmpty() }.toTypedArray()
        for (i in arr.indices) {
            list.add(arr[i])
        }
        return list
    }

    /**
     * 转化成linkList
     *
     * @param input
     * @param splitChar
     * @return
     */
    fun splitToLinkList(input: String, splitChar: String?): LinkedList<String> {
        val list = LinkedList<String>()
        val arr = input.split(splitChar!!).dropLastWhile { it.isEmpty() }.toTypedArray()
        for (i in arr.indices) {
            list.add(arr[i])
        }
        return list
    }

    /**
     * 转化成linkList
     *
     * @param input
     * @param splitChar
     * @return
     */
    fun splitToHashSet(input: String, splitChar: String?): HashSet<String> {
        val hashSet = HashSet<String>()
        val arr = input.split(splitChar!!).dropLastWhile { it.isEmpty() }.toTypedArray()
        for (i in arr.indices) {
            hashSet.add(arr[i])
        }
        return hashSet
    }

    fun splitToSet(input: String, splitChar: String?): Set<String> {
        val set = HashSet<String>()
        val arr = input.split(splitChar!!).toTypedArray()
        for (i in arr.indices) {
            if (hasText(arr[i])) {
                set.add(arr[i])
            }
        }
        return set
    }

    fun listToString(list: List<*>?, separator: String?): String {
        if (list == null || list.size == 0) return ""
        val sb = StringBuilder(list[0].toString())
        for (i in 1 until list.size) {
            sb.append(separator).append(list[i])
        }
        return sb.toString()
    }

    fun setToString(list: Set<String?>?, separator: String): String {
        if (list == null || list.size == 0) return ""
        val iterator: Iterator<*> = list.iterator()
        val sb = StringBuilder()
        while (iterator.hasNext()) {
            sb.append(separator).append(iterator.next())
        }
        sb.delete(0, separator.length)
        return sb.toString()
    }

    fun isNumeric(str: String): Boolean {
        return if (isEmpty(str)) {
            false
        } else str.matches("^-?[0-9]+".toRegex())
    }

    fun isPositiveNumber(str: String): Boolean {
        return if (isEmpty(str)) {
            false
        } else str.matches("^[0-9]+".toRegex())
    }

    fun getStringOrEmpty(str: Any?): String {
        return if (str == null || str.toString().length == 0) {
            ""
        } else str.toString()
    }

    //特殊字符替换
    fun escapeSequence(oldString: String?): String {
        var oldString = oldString
        if (null == oldString || "" == oldString) {
            return ""
        }
        //&字符一定要先替换
        oldString = oldString.replace("&", "&amp;")
        oldString = oldString.replace("<", "&lt;")
        oldString = oldString.replace(">", "&gt;")
        oldString = oldString.replace("\'", "&apos;")
        oldString = oldString.replace("\"", "&quot;")
        return oldString
    }

    fun getProperties(infoStr: String, separator: String?): Map<String, String> {
        val map = HashMap<String, String>()
        if (StringUtils.isEmpty(infoStr)) {
            return map
        }
        val infoSplits = infoStr.split(separator!!).dropLastWhile { it.isEmpty() }.toTypedArray()
        for (subInfo in infoSplits) {
            val splits = subInfo.split("=").dropLastWhile { it.isEmpty() }.toTypedArray()
            if (splits.size == 2 && !isEmpty(splits[0]) && !isEmpty(splits[1])) {
                map[splits[0].toUpperCase()] = splits[1]
            }
        }
        return map
    }
}

