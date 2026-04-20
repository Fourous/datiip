package com.datiip.rt.functor.scalar.date

import java.util.Date

/**
 * 10位时间戳格式转换器
 *
 * created by Xiao Zeng on 2020/7/28
 */
class Timestamp10Handler : DateHandler {
    override fun handle(date: Date, dateFormat: String?): String {
        return (date.time / 1000).toString()
    }
}
