package com.datiip.rt.functor.scalar.date

import java.text.SimpleDateFormat
import java.util.Date

/**
 * SimpleDateFormat格式转换器
 *
 * created by Xiao Zeng on 2020/7/28
 */
class JavaDateFormatHandler : DateHandler {

    override fun handle(date: Date, dateFormat: String?): String {
        val format = dateFormat ?: "yyyy-MM-dd HH:mm:ss"
        return SimpleDateFormat(format).format(date)
    }
}
