package com.datiip.rt.functor.scalar.date

import java.util.Date

/**
 * 日期解析接口
 *
 * created by Xiao Zeng on 2020/7/28
 */
interface DateParser {
    /**
     * 解析日期
     *
     * @param date 待解析的日期
     * @param dateType 待解析的日期的承载类型
     * @param dateFormat 解析的格式
     */
    fun parse(date: Any, dateType: Class<*>, dateFormat: String?): Date
}
