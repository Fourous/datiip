package com.datiip.rt.functor.dataflow.substring

import com.datiip.rt.common.row.RowUtil
import org.apache.flink.types.Row
import java.io.Serializable
import java.util.function.Function

/**
 * created by Xiao Zeng on 2020/9/11
 */
class CharSequenceSubstring(
    val columnIndex: Int,
    val keepOrigin: Boolean,
    val substringRule: String,
    val targetString: String
) : Function<Row, Row>, Serializable {

    override fun apply(t: Row): Row {
        val replaceStrategy = ReplaceRuleEnum.valueOf(substringRule).function
        val index = columnIndex

        val origin = t.getField(index) as String
        val substring = try {
            replaceStrategy.apply(origin, targetString)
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
