package com.datiip.rt.functor.dataflow.state

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import org.apache.flink.api.common.functions.RuntimeContext
import org.apache.flink.api.common.state.MapState
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.io.Serializable
import java.util.concurrent.TimeUnit

/**
 * created by Xiao Zeng on 2020/11/16
 */
class LastValue(
    subProperties: Map<String, Any>,
    val indices: List<Int>,
    val modelID: String,
    val keyIndex: Int
) : StateStrategy(subProperties), Serializable {

    private val logger = LoggerFactory.getLogger(LastValue::class.java)
    private var timeUnit: TimeUnit
    private var timeSize: Long
    private var timeOutInterval: Long

    // 记录上次数据特定列的值
    private lateinit var lastSingleValue: MapState<String, Row>

    init {
        if (timeOut) {
            val timeUnitString = subProperties["timeUnit"] as String?
            timeUnit = if (timeUnitString.isNullOrEmpty()) TimeUnit.MINUTES else TimeUnit.valueOf(timeUnitString)
            timeSize = (subProperties["timeSize"] as String?)?.toLong() ?: 10L
            timeOutInterval = timeUnit.toMillis(timeSize)
            logger.info("time out interval: $timeOutInterval")
        } else {
            timeUnit = TimeUnit.MILLISECONDS
            timeSize = 0L
            timeOutInterval = -1L
        }
    }

    override fun init(runtimeContext: RuntimeContext) {
        super.init(runtimeContext)
        val lastSingleValueDescriptor: MapStateDescriptor<String, Row> = MapStateDescriptor<String, Row>("lastSingleValue", Types.STRING, TypeInformation.of(Row::class.java))
        lastSingleValue = runtimeContext.getMapState(lastSingleValueDescriptor)
    }

    override fun handle(
        value: Row,
        ctx: KeyedProcessFunction<Tuple, Row, Row>.Context,
        out: Collector<Row>
    ) {
        // 获取数据信息
        val streamData = RowTypeInfos.parse(value)
        val tableName = streamData.tableName
        val modelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else modelID
        val missionID = streamData.missionID
        val tableDataString = streamData.tableData
        val resultTableName = streamData.resultTableName
        val resultData = streamData.resultData
        val calculateRow = if (resultTableName.isNotEmpty()) resultData else RowUtil.fromTableData(tableDataString)
        val key = if (keyIndex == -1) "value_with_no_key" else calculateRow.getField(keyIndex) as String
        // 拿到指定列的值
        val targetValue = Row(indices.size)
        for (i in indices.indices) {
            targetValue.setField(i, calculateRow.getField(indices[i]))
        }
        // 获取当前时间
        val currentTimestamp = ctx.timestamp() ?: System.currentTimeMillis()
        logger.info("current timestamp: $currentTimestamp")
        // 获取上次时间、更新上次数据到来时间
        val last = lastTimestampM.get(key) ?: currentTimestamp
        lastTimestampM.put(key, currentTimestamp)
        // 更新缓存的上一次数据行
        rowM.put(key, value)
        // 拿到缓存的上一次的数据值并更新为当前数据值
        val oldValue = lastSingleValue.get(key) ?: Row(indices.size)
        lastSingleValue.put(key, targetValue)
        if (timeOut) {
            // 如果设置了超时，则注册定时器，触发数据清理、数据输出、时间更新
            val next = currentTimestamp + timeOutInterval
            ctx.timerService().registerProcessingTimeTimer(next)
            logger.info("next time out timestamp: $next")
        }
        // 封装结果数据
        val data = Row(5)
        data.setField(0, key)
        data.setField(1, RowUtil.joinToString(oldValue, "_"))
        data.setField(2, RowUtil.joinToString(targetValue, "_"))
        data.setField(3, last.toString())
        data.setField(4, currentTimestamp.toString())
        // 封装flink数据
        val result = Row(6)
        result.setField(0, tableName)
        result.setField(1, modelID)
        result.setField(2, missionID)
        result.setField(3, tableDataString)
        result.setField(4, "state")
        result.setField(5, data)
        out.collect(result)
    }

    override fun timeOut(
        timestamp: Long,
        ctx: KeyedProcessFunction<Tuple, Row, Row>.OnTimerContext,
        out: Collector<Row>
    ) {
        lastTimestampM.entries().filter {
            timestamp - it.value >= timeOutInterval
        }.forEach {
            // 如果达到超时的配置，则输出数据
            val key = it.key
            val last = it.value
            logger.info("last data timestamp: $last")
            // 获取上次的数据，拿到tableName、modelID、missionID、tableData等信息
            val lastRow = rowM.get(key)
            val streamData = RowTypeInfos.parse(lastRow)
            val tableName = streamData.tableName
            val modelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else modelID
            val missionID = streamData.missionID
            val tableDataString = streamData.tableData
            // 获取上一次指定列的值
            val oldValue = lastSingleValue.get(key) ?: Row(indices.size)
            // 封装result data数据
            val data = Row(5)
            data.setField(0, key)
            data.setField(1, RowUtil.joinToString(oldValue, "_"))
            data.setField(2, "")
            data.setField(3, last.toString())
            data.setField(4, timestamp.toString())
            logger.info("time out! emit data. $data")
            // 封装flink数据
            val result = Row(6)
            result.setField(0, tableName)
            result.setField(1, modelID)
            result.setField(2, missionID)
            result.setField(3, tableDataString)
            result.setField(4, "state")
            result.setField(5, data)
            out.collect(result)
        }
    }
}
