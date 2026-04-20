package com.datiip.rt.functor.scalar.date

/**
 * 日期类型枚举
 *
 * created by Xiao Zeng on 2020/7/28
 */
enum class DateFormatEnum(
    val dateParser: DateParser,
    val dateHandler: DateHandler
) {
    // 10位时间戳
    TIMESTAMP_10(Timestamp10Parser(), Timestamp10Handler()),
    // 13位时间戳
    TIMESTAMP_13(Timestamp13Parser(), Timestamp13Handler()),
    // SimpleDateFormat格式
    SIMPLE_DATE_FORMAT(JavaDateFormatParser(), JavaDateFormatHandler())
}
