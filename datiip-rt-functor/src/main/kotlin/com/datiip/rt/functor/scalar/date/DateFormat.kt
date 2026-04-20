package com.datiip.rt.functor.scalar.date

import com.datiip.rt.functor.scalar.ScalarFunctor
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory

/**
 * 日期转换算子
 *
 * created by Xiao Zeng on 2020/7/28
 */
class DateFormat(
    inColumns: List<Int>,
    outColumns: List<Int>,
    properties: Map<String, Any>
) : ScalarFunctor {

    /**
     * 待转换的数据列下标
     */
    private val inIndex = inColumns[0]

    /**
     * 转换后的数据写入位置
     */
    private val outIndex = outColumns[0]

    /**
     * 待转换的日期格式类型，根据不同的类型选择不同的handler
     */
    private val source: String = properties["source"] as String

    /**
     * 原始日期格式
     */
    private val sourceFormat: String? = properties["sourceFormat"] as String?

    /**
     * 目标日期格式类型，根据类型选择不同的handler
     */
    private val target: String = properties["target"] as String

    /**
     * 目标数据格式
     */
    private val targetFormat: String? = properties["targetFormat"] as String?
    private val logger = LoggerFactory.getLogger(DateFormat::class.java)

    override fun invoke(row: Row) {
        try {
            val dataValue = row.getField(inIndex)
            val dateParser = DateFormatEnum.valueOf(source).dateParser
            val sourceDate = dateParser.parse(dataValue, dataValue.javaClass, sourceFormat)
            val dateHandler = DateFormatEnum.valueOf(target).dateHandler
            val targetDate = dateHandler.handle(sourceDate, targetFormat)
            row.setField(outIndex, targetDate)
        } catch (e: Exception) {
            logger.error("invoke date format exceptionally, ${e.message}")
        }
    }
}
