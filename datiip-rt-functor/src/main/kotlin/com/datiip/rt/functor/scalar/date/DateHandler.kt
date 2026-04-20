package com.datiip.rt.functor.scalar.date

import java.util.Date

/**
 * 日期转换接口
 *
 * created by Xiao Zeng on 2020/7/28
 */
interface DateHandler {
    /**
     * 转换日期
     *
     * @param date 待转换的时间
     * @param dateFormat 待转换的日期格式
     */
    fun handle(date: Date, dateFormat: String?): String
}
