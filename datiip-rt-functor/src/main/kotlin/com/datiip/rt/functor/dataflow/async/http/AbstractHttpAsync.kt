package com.datiip.rt.functor.dataflow.async.http

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.async.AsyncFunctionFactory
import com.datiip.rt.functor.dataflow.voice.async.VoicePrintIdentify
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.AsyncDataStream
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.types.Row
import java.util.Arrays
import java.util.concurrent.TimeUnit

/**
 * http异步关联父类
 *
 * created by Xiao Zeng on 2020/12/11
 */
abstract class AbstractHttpAsync<T>(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    /**
     * 由子类初始化，根据实际需求定义
     */
    lateinit var ruleDescriptor: MapStateDescriptor<String, T>
    lateinit var columns: List<String>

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
        columns = if (resultDataIndex == -1) {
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

        val outColumns = columns.toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(outColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )

        val functor = runlet.functors[0]
        val properties = functor["properties"]
        val timeOut = (properties["timeOut"] as TextNode?)?.textValue()?.toLong() ?: 10
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: TimeUnit.MINUTES.name
        val capacity = (properties["capacity"] as TextNode?)?.textValue()?.toInt() ?: 200
        val timeUnit = TimeUnit.valueOf(timeUnitString)
        val functorName = (functor["functor"] as TextNode).textValue()

        val asyncFunction = AsyncFunctionFactory.getHttpAsync(functorName)
        val broadcastDataStream = inFlinkStream.dataStream.connect(missionStream.broadcast(ruleDescriptor))
            .process(handleBroadcast())
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.EITHER(dataTypes, getBroadcastTypeInformation()),
                        Types.STRING,
                        Types.BOOLEAN,
                        Types.INT,
                        getBroadcastTypeInformation()
                    ),
                    arrayOf(
                        "tableName",
                        "modelID",
                        "missionID",
                        "tableData",
                        "resultTableName",
                        "resultData",
                        "recallDescribe",
                        "isData",
                        "retry",
                        "TRule"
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
                        getResultDataRowTypeInfo(),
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

    /**
     * 处理广播数据
     */
    abstract fun handleBroadcast(): BroadcastProcessFunction<Row, ObjectNode, Row>

    /**
     * 最终返回的流的名称，每个算子返回的名称应当唯一
     */
    abstract fun getOutStreamName(): String

    /**
     * 定义广播的输出数据类型，是mission提交的任务条件实体
     */
    abstract fun getBroadcastTypeInformation(): TypeInformation<T>

    /**
     * 结果数据的类型描述
     */
    abstract fun getResultDataRowTypeInfo(): RowTypeInfo
}
