package com.datiip.rt.functor.scalar.date

import java.util.Date

/**
 * 13位时间戳转换器
 *
 * created by Xiao Zeng on 2020/7/28
 */
class Timestamp13Handler : DateHandler {
    override fun handle(date: Date, dateFormat: String?): String {
        return date.time.toString()
    }
}
