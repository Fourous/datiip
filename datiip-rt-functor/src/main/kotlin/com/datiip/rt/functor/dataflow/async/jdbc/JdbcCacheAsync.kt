package com.datiip.rt.functor.dataflow.async.jdbc

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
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
import java.util.Arrays
import java.util.concurrent.TimeUnit
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.row.TsData

/**
 * created by Xiao Zeng on 2020/12/11
 */
open class JdbcCacheAsync(val modelID: String, val runlet: Runlet) : DataflowFunctor {
    private val logger = LoggerFactory.getLogger(JdbcAsync::class.java)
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
        val resourceID = (properties["resourceID"] as TextNode).textValue()
        val timeUnit = TimeUnit.valueOf(timeUnitString)
        // 查询数据库的metadata，构建rowtypeinfo
        val resource = dataFactoryService.getResource(resourceID)
        logger.info("externalTableColumns:${resource.columns}")
        val externalTableColumns = resource.columns.map { it.name }
        if (externalTableColumns.isEmpty()) throw IllegalArgumentException("can not access target columns of ${resource.tableName}")
        this.externalColumns = externalTableColumns
        //关联的字段
        val correlationColumns = properties["conditionColumns"] as ArrayNode
        if (correlationColumns.size() != 2) {
            throw IllegalArgumentException("conditionColumns should have two elements.")
        }
        // 关联字段的下标
        val indices1: MutableList<Int> = mutableListOf()
        val indices2: MutableList<Int> = mutableListOf()
        val streamConfig1 = correlationColumns[0] as ObjectNode
        val streamConfig2 = correlationColumns[1] as ObjectNode
        val targetStream1 = (streamConfig1["stream"] as TextNode).textValue()
        val targetStream2 = (streamConfig2["stream"] as TextNode).textValue()
        if (targetStream1 == targetStream2) {
            // 资源名称相同时，根据字段存在性确定流的对应关系
            val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
            val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
            indices1.addAll(targetColumns1.map { columns.indexOf(it) })
            indices2.addAll(targetColumns2.map { externalTableColumns.indexOf(it) })
            if (indices1.contains(-1) || indices2.contains(-1)) {
                indices1.clear()
                indices2.clear()
                indices1.addAll(targetColumns1.map { externalTableColumns.indexOf(it) })
                indices2.addAll(targetColumns2.map { columns.indexOf(it) })
            }
        } else {
            if (targetStream1 == streamName) {
                val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices1.addAll(targetColumns1.map { columns.indexOf(it) })
                val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices2.addAll(targetColumns2.map { externalTableColumns.indexOf(it) })
            } else {
                val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices1.addAll(targetColumns1.map { externalTableColumns.indexOf(it) })
                val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices2.addAll(targetColumns2.map { columns.indexOf(it) })
            }
        }
        if (indices1.size != indices2.size || indices1.size == 0 || indices2.size == 0) {
            throw IllegalArgumentException("conditionColumns columns is not matched.")
        }
        if (indices1.contains(-1) || indices2.contains(-1)) {
            throw IllegalArgumentException("correlation columns does not exists.")
        }
        val externalConditionColumns = indices2.map { "${externalTableColumns[it]} = ?" }
        val externalConditionColumnsName = indices2.map { externalTableColumns[it] }
        val sqlBuilder = StringBuilder("SELECT ")
        sqlBuilder.append(externalTableColumns.joinToString(", "))
            .append(" FROM ").append(resource.tableName)
            .append(" WHERE ").append(externalConditionColumns.joinToString(" AND "))

        val preSqlBuilder = StringBuilder("SELECT ")
        preSqlBuilder.append(externalTableColumns.joinToString(", "))
            .append(" FROM ").append(resource.tableName)
            .append(" WHERE ").append(" rownum <= " + ApplicationConfig.preCacheNum)

        val functorName = (functor["functor"] as TextNode).textValue()
        val redisConfig = ApplicationConfig.redisConfig.toJSON()
        val asyncFunction = AsyncFunctionFactory.getJdbcCacheAsync(functorName,
            resource.datalake, externalTableColumns, externalConditionColumnsName,
            sqlBuilder.toString(), preSqlBuilder.toString(), indices1, resourceID,
            ApplicationConfig.cacheExpire, ApplicationConfig.capacity, redisConfig)

        //外部表字段重命名
        val newExternalColumns = externalTableColumns.map {
            val cols = columns.map {it1->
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
                        dataTypes,
                        Types.STRING
                    ),
                    arrayOf(
                        "tableName",
                        "modelID",
                        "missionID",
                        "tableData",
                        "resultTableName",
                        "resultData",
                        "recallDescribe"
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
                        dataTypes,
                        Types.STRING
                    ),
                    arrayOf(
                        "tableName",
                        "modelID",
                        "missionID",
                        "tableData",
                        "resultTableName",
                        "resultData",
                        "recallDescribe"
                    )
                )
            )
        return mapOf(getOutStreamName() to FlinkStream(inFlinkStream.metadata, outDataStream))
    }

    open fun getOutStreamName(): String {
        return "jdbcCacheAsync"
    }

    open fun coProcess():CoProcessFunction<Row, ObjectNode, Row> {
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

                val tag = TsData(runletName, functorName, "functor:jdbcCacheAsync, do:weibiaoguanlian" , "", "")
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
                result.setField(4, "jdbcCacheAsync")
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
