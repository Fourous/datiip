package com.datiip.rt.functor.dataflow.substring

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.scalar.date.JavaDateFormatHandler
import com.datiip.rt.functor.scalar.date.JavaDateFormatParser
import com.datiip.rt.functor.scalar.date.Timestamp10Parser
import com.datiip.rt.functor.scalar.date.Timestamp13Parser
import org.apache.flink.types.Row
import java.io.Serializable
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/11
 */
class DateSubstring(
    val columnIndex: Int,
    val keepOrigin: Boolean,
    val year: Boolean,
    val month: Boolean,
    val day: Boolean,
    val hour: Boolean,
    val minute: Boolean,
    val second: Boolean
) : Function<Row, Row>, Serializable {

    override fun apply(t: Row): Row {
        val index = columnIndex
        val dateFormat = StringBuilder()
        if (!year) {
            dateFormat.append("yyyy")
        }
        if (!month) {
            if (dateFormat.isNotEmpty()) dateFormat.append("-")
            dateFormat.append("MM")
        }
        if (!day) {
            if (dateFormat.isNotEmpty()) dateFormat.append("-")
            dateFormat.append("dd")
        }
        if (!hour || !minute || !second) {
            dateFormat.append(" ")
        }
        val timeFormat = StringBuilder()
        if (!hour) {
            timeFormat.append("HH")
        }
        if (!minute) {
            if (timeFormat.isNotEmpty()) timeFormat.append(":")
            timeFormat.append("mm")
        }
        if (!second) {
            if (timeFormat.isNotEmpty()) timeFormat.append(":")
            timeFormat.append("ss")
        }
        dateFormat.append(timeFormat.toString())

        val origin = t.getField(index) as String
        val dateParser = when (origin.length) {
            10 -> Timestamp10Parser()
            13 -> Timestamp13Parser()
            else -> JavaDateFormatParser()
        }
        val substring = try {
            val date = dateParser.parse(origin, origin.javaClass, "yyyy-MM-dd HH:mm:ss")
            if (dateFormat.isEmpty()) "" else JavaDateFormatHandler().handle(date, dateFormat.toString())
        } catch (e: Exception) {
            e.printStackTrace()
            ""
        }

        return if (keepOrigin) {
            RowUtil.newSize(t, t.arity + 1).apply {
                setField(t.arity, substring)
            }
        } else {
            val result = Row(t.arity)
            var step = 0
            for (i in 0 until t.arity) {
                if (i != index) {
                    result.setField(step++, t.getField(i))
                }
            }
            result.setField(t.arity - 1, substring)
            result
        }
    }

}
