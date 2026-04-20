package com.datiip.rt.functor.dataflow.async.jdbc

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.datafactory.DataFactoryServiceImpl
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.async.AsyncFunctionFactory
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.AsyncDataStream
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.*
import java.util.concurrent.TimeUnit

/**
 * created by Xiao Zeng on 2020/12/11
 */
open class RedisValueKeyAsync(val modelID: String, val runlet: Runlet) : DataflowFunctor {
    private val logger = LoggerFactory.getLogger(RedisValueKeyAsync::class.java)
    private val dataFactoryService = DataFactoryServiceImpl()

    lateinit var externalColumns: List<String>

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size != 1) {
            throw IllegalArgumentException("async functor can only have one depend.")
        }
        val (dataflowName, streamName) = depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")

        val inputTypeInfo = inFlinkStream.dataStream.type as RowTypeInfo
        // 不包含resultData一定是输入算子，如果是输入算子则使用tableData进行计算，否则使用resultData进行计算
        val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")
        val columns = if (resultDataIndex == -1) {
            // 是输入算子则使用tableData进行计算，输入算子的streamName是resourceID
            inFlinkStream.metadata.tables.find { it.name == streamName }?.columns?.map { it.name }
                ?: throw IllegalArgumentException("$streamName does not exists.")
        } else {
            // 使用resultData进行计算
            (inputTypeInfo.getTypeAt<Row>(resultDataIndex) as RowTypeInfo).fieldNames.toList()
        }

        val tableNameIndex = inputTypeInfo.getFieldIndex("tableName")
        if (tableNameIndex == -1) {
            throw IllegalArgumentException("No tableName field in dataStream")
        }

        val tableDataIndex = inputTypeInfo.getFieldIndex("tableData")
        if (tableDataIndex == -1) {
            throw IllegalArgumentException("No tableData field in dataStream")
        }

        val functor = runlet.functors[0]
        val properties = functor["properties"]
        val timeOut = (properties["timeOut"] as TextNode?)?.textValue()?.toLong() ?: 2
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: TimeUnit.MINUTES.name
        val capacity = (properties["capacity"] as TextNode?)?.textValue()?.toInt() ?: 100
        val timeUnit = TimeUnit.valueOf(timeUnitString)

        val keyPrefix = (properties["keyPrefix"] as TextNode?)?.textValue() ?: "default"
        val keySeperator = (properties["keySeperator"] as TextNode?)?.textValue() ?: "@"
        val clusterEnabled = (properties["clusterEnabled"] as TextNode?)?.textValue() ?: "false"
        val hosts = (properties["hosts"] as TextNode?)?.textValue() ?: ""
        val cacheExpire = (properties["cacheExpire"] as TextNode?)?.textValue() ?: "3000"
        val cacheCapacity = (properties["cacheCapacity"] as TextNode?)?.textValue() ?: "100000"
        val failCacheExpire = (properties["failCacheExpire"] as TextNode?)?.textValue() ?: "600"
        val forceOverwrite = (properties["forceOverwrite"] as TextNode?)?.textValue()?.toBoolean() ?: false
        val correlationColumns = (properties["conditionColumns"] as ArrayNode)?.map { (it as TextNode).textValue() }
        this.externalColumns = correlationColumns
        val quickKVPros = Properties()
        quickKVPros.put("redis.clusterEnabled", clusterEnabled)
        quickKVPros.put("redis.hosts", hosts)
        quickKVPros.put("cacheExpire", cacheExpire)
        quickKVPros.put("failCacheExpire", failCacheExpire)
        quickKVPros.put("capacity", cacheCapacity)
        quickKVPros.put("instanceId", streamName)

        // 关联字段的下标
        val indices1: MutableList<Int> = mutableListOf()
        indices1.addAll(correlationColumns.map { columns.indexOf(it) })

        // 查询数据库的metadata，构建rowtypeinfo
        //val resource = dataFactoryService.getResource(resourceID)
        //logger.info("externalTableColumns:${resource.columns}")
        //val externalTableColumns = resource.columns.map { it.name }
        //if (externalTableColumns.isEmpty()) throw IllegalArgumentException("can not access target columns of ${resource.tableName}")
        //this.externalColumns = externalTableColumns
        //关联的字段


        val functorName = (functor["functor"] as TextNode).textValue()
        val asyncFunction = AsyncFunctionFactory.getRedisKeyValueAsync(functorName,
            correlationColumns, quickKVPros, indices1, keyPrefix, keySeperator)

        //外部表字段重命名
        val newExternalColumns = correlationColumns.map {
            val cols = columns.map { it1 ->
                it1.toUpperCase()
            }
            if (cols.indexOf(it.toUpperCase()) != -1) it + "1" else it
        }
        val outColumns = (columns + newExternalColumns).toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(outColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )

        val broadcastDataStream = inFlinkStream.dataStream.connect(missionStream)
            .process(coProcess())
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        dataTypes
                    ),
                    arrayOf(
                        "tableName",
                        "modelID",
                        "missionID",
                        "tableData",
                        "resultTableName",
                        "resultData"
                    )
                )
            ).forward()
        val outDataStream = AsyncDataStream.unorderedWait(broadcastDataStream, asyncFunction, timeOut, timeUnit, capacity)
            .name(runlet.name)
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        dataTypes
                    ),
                    arrayOf(
                        "tableName",
                        "modelID",
                        "missionID",
                        "tableData",
                        "resultTableName",
                        "resultData"
                    )
                )
            )
        return mapOf(getOutStreamName() to FlinkStream(inFlinkStream.metadata, outDataStream))
    }

    open fun getOutStreamName(): String {
        return "redisValueKeyAsync"
    }

    open fun coProcess(): CoProcessFunction<Row, ObjectNode, Row> {
        val runletName = runlet.name
        val functor = runlet.functors[0]
        val functorName = (functor["functor"] as TextNode).textValue()
        val thisModelID = modelID
        val externalColumnsSize = externalColumns.size
        return object : CoProcessFunction<Row, ObjectNode, Row>() {
            override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                val streamData = RowTypeInfos.parse(value)
                val tableName = streamData.tableName
                val rowModelID = if (streamData.modelID.isEmpty()) streamData.modelID else thisModelID
                val missionID = streamData.missionID
                val tableDataString = streamData.tableData
                val resultTableName = streamData.resultTableName
                val resultData = streamData.resultData
                val calculateRow = if (resultTableName.isEmpty()) RowUtil.fromTableData(tableDataString) else resultData
                val data = Row(calculateRow.arity + externalColumnsSize)
                val length = calculateRow.arity
                for (i in 0 until length) {
                    data.setField(i, calculateRow.getField(i))
                }
                for (i in length until data.arity) {
                    data.setField(i, "")
                }

                val tag = TsData(runletName, functorName, "functor:redisValueKeyAsync, do:redisWeibiaoguanlian" , "", "")
                val tagStr = tag.toString()
                val recallDescribe = streamData.recallDescribe
                val newRecall = if (recallDescribe.isBlank()) {
                    tagStr
                } else {
                    "$recallDescribe###$tagStr"
                }


                val result = Row(7)
                result.setField(0, tableName)
                result.setField(1, rowModelID)
                result.setField(2, missionID)
                result.setField(3, tableDataString)
                result.setField(4, "redisValueKeyAsync")
                result.setField(5, data)
                result.setField(6, newRecall)
                out.collect(result)
            }

            override fun processElement2(json: ObjectNode, ctx: Context, out: Collector<Row>) {
                // do nothing
            }
        }
    }
}
