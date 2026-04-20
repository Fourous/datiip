package com.datiip.rt.functor.dataflow.state

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import org.apache.flink.api.common.functions.RuntimeContext
import org.apache.flink.api.common.state.MapState
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.api.java.typeutils.ListTypeInfo
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.io.Serializable
import java.util.concurrent.TimeUnit

/**
 * created by Xiao Zeng on 2020/11/16
 */
class ValueCollection(
    subProperties: Map<String, Any>,
    val indices: List<Int>,
    val modelID: String,
    val keyIndex: Int
) : StateStrategy(subProperties), Serializable {

    private val logger = LoggerFactory.getLogger(ValueCollection::class.java)
    private val timeUnit = TimeUnit.valueOf((subProperties["timeUnit"] as String?) ?: TimeUnit.MINUTES.name)
    private val timeSize = (subProperties["timeSize"] as String?)?.toLong() ?: 10L
    private val timeOutInterval = timeUnit.toMillis(timeSize)

    init {
        if (!timeOut) {
            logger.warn("collection state configuration [timeOut] must be true, but it is set to false, ignored this.")
        }
    }

    // 记录时间段内特定列的所有数据值
    private lateinit var valueCollectionM: MapState<String, MutableList<Row>>

    // 执行清理的时间
    private lateinit var cleanTimeM: MapState<String, Long>

    override fun init(runtimeContext: RuntimeContext) {
        super.init(runtimeContext)
        val valueCollectionDescriptor: MapStateDescriptor<String, MutableList<Row>> = MapStateDescriptor<String, MutableList<Row>>("valueCollection", Types.STRING, ListTypeInfo<Row>(Row::class.java))
        val cleanTimeDescriptor: MapStateDescriptor<String, Long> = MapStateDescriptor("cleanTime", String::class.java, Long::class.java)
        valueCollectionM = runtimeContext.getMapState(valueCollectionDescriptor)
        cleanTimeM = runtimeContext.getMapState(cleanTimeDescriptor)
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

        val key = if (keyIndex == -1) "value_collection_with_no_key" else calculateRow.getField(keyIndex) as String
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
        // 将当前值加入到数据集合中
        val valueList = valueCollectionM.get(key) ?: mutableListOf()
        valueList.add(targetValue)
        valueCollectionM.put(key, valueList)
        // 封装当前时间段的值集合
        val valueCollectionString = valueList.joinToString(",") { RowUtil.joinToString(it, "_") }
        // 获取数据聚合的起始时间
        val cleanTimestamp = cleanTimeM.get(key) ?: currentTimestamp
        cleanTimeM.put(key, cleanTimestamp)

        // 注册定时器，触发数据清理、数据输出、时间更新
        val next = currentTimestamp + timeOutInterval
        ctx.timerService().registerProcessingTimeTimer(next)
        logger.info("next time out timestamp: $next")
        // 封装结果数据
        val data = Row(5)
        data.setField(0, cleanTimestamp.toString())
        data.setField(1, currentTimestamp.toString())
        data.setField(2, key)
        data.setField(3, valueCollectionString)
        data.setField(4, last.toString())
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
            val valueCollectionString = valueCollectionM.get(key).joinToString(",")
            // 清空缓存集合
            this.valueCollectionM.get(key)?.clear()
            // 更新清理时间
            val cleanTimestamp = cleanTimeM.get(key) ?: timestamp
            cleanTimeM.put(key, cleanTimestamp)
            // 封装result data数据
            val data = Row(5)
            data.setField(0, cleanTimestamp.toString())
            data.setField(1, timestamp.toString())
            data.setField(2, key)
            data.setField(3, valueCollectionString)
            data.setField(4, last.toString())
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
