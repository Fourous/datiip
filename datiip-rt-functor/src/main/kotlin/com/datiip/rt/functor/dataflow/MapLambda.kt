/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.FunctorFactory
import com.datiip.rt.functor.scalar.ScalarFunctor
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import java.util.Arrays
import com.datiip.rt.metadata.model.ScalarFunctor as ScalarFunctorConf

/**
 * 格式转换算子框架
 *
 * Created by YouWei Zhang on 2020/4/5.
 */
class MapLambda(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    companion object {
        /**
         * 读取runlet配置
         *
         * @param tableName 表资源id
         * @param columns 待处理的资源结构信息
         * @param functorConfList scalar算子集合
         */
        fun parseConfig(
            tableName: String,
            columns: List<String>,
            functorConfList: List<ScalarFunctorConf>
        ): Pair<List<String>, Map<String, List<ScalarFunctor>>> {
            val functorObjList = mutableListOf<Pair<String, ScalarFunctor>>()
            val newAddColumns = mutableListOf<String>()

            /**
             * 解析scalar算子配置
             *
             * @param conf scalar算子配置
             */
            fun parseFunctor(conf: ScalarFunctorConf) {
                // scalar算子需要处理的字段列表
                val inColumns = conf.inColumns.map { columnName ->
                    val index = columns.indexOf(columnName)
                    if (index == -1) {
                        throw IllegalArgumentException("Column ($columnName) not found in ($tableName)")
                    }
                    index
                }
                // scalar算子输出的字段列表信息，如果存在则覆盖原有的值，如果不存在则增加输出字段的个数
                val outColumns = conf.outColumns.map { columnName ->
                    var index = columns.indexOf(columnName)
                    if (index == -1) {
                        // 输出的字段不存在，将新增的字段添加到列表中
                        index = newAddColumns.indexOf(columnName)
                        if (index == -1) {
                            newAddColumns.add(columnName)
                        }
                        // 计算新增的字段在结果数据中的下标
                        index = newAddColumns.indexOf(columnName)
                        index += columns.size
                    }
                    index
                }
                // 获取scalar算子实例
                val functorObj = FunctorFactory.getScalarFunctor(
                    conf.functor, inColumns, outColumns, conf.properties
                ) ?: throw IllegalArgumentException("Not support scalar functor ${conf.functor}")
                // 添加scalar算子到算子列表中
                functorObjList.add(Pair(tableName, functorObj))
            }
            // 遍历格式转换算子列表，依次进行解析
            functorConfList.forEach { functorConf ->
                parseFunctor(functorConf)
            }
            // 生成结果表结构
            val newColumns = columns + newAddColumns
            val tableFunctorsM = functorObjList
                .groupBy { it.first }
                .mapValues { it.value.map { iit -> iit.second } }

            return Pair(newColumns, tableFunctorsM)
        }
    }

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size > 1) {
            throw IllegalArgumentException("MapLambda functor can only have one depend.")
        }
        val (dataflowName, streamName) = runlet.depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")
        val functorConfList = runlet.getScalarFunctors()

        // 获取前置输入的rowTypeInfo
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
        // 解析格式转换算子列表，生成新的结果表结构，实例化对应的scalar算子
        val (newColumnNames, tableFunctorsM) = parseConfig(streamName, columns, functorConfList)

        val tableNameIndex = inputTypeInfo.getFieldIndex("tableName")
        if (tableNameIndex == -1) {
            throw IllegalArgumentException("No tableName field in dataStream")
        }

        val tableDataIndex = inputTypeInfo.getFieldIndex("tableData")
        if (tableDataIndex == -1) {
            throw IllegalArgumentException("No tableData field in dataStream")
        }

        val modelIDIndex = inputTypeInfo.getFieldIndex("modelID")
        val missionIDIndex = inputTypeInfo.getFieldIndex("missionID")

        val outColumns = newColumnNames.toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(outColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )

        val outDataStream =
            inFlinkStream.dataStream
                .connect(missionStream)
                .process(object : CoProcessFunction<Row, ObjectNode, Row>() {

                    override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                        val tableName = value.getField(tableNameIndex) as String
                        val tableDataString = value.getField(tableDataIndex) as String
                        var calculateRow = if (resultDataIndex != -1) {
                            value.getField(resultDataIndex) as Row
                        } else {
                            RowUtil.fromTableData(tableDataString)
                        }

                        val newSize = outColumns.size
                        if (newSize > calculateRow.arity) {
                            calculateRow = RowUtil.newSize(calculateRow, newSize)
                        }
                        // 获取该资源对应的格式转换scalar算子列表
                        val transforms = tableFunctorsM[tableName]
                        // 如果算子列表为空，则不对数据进行转换，直接返回原值
                        if (transforms == null || transforms.isEmpty()) {
                            out.collect(value)
                            return
                        }
                        // 依次执行scalar算子逻辑，对数据进行转换
                        transforms.forEach { transform -> transform(calculateRow) }

                        val rowModelID = if (modelIDIndex != -1) value.getField(modelIDIndex) as String else ""
                        val missionID = if (missionIDIndex != -1) value.getField(missionIDIndex) as String else ""
                        // 需要与return的map的key相同
                        val resultTableName = "mapLambda"

                        val result = Row(6)
                        result.setField(0, tableName)
                        result.setField(1, rowModelID)
                        result.setField(2, missionID)
                        result.setField(3, tableDataString)
                        result.setField(4, resultTableName)
                        result.setField(5, calculateRow)
                        out.collect(result)
                    }

                    override fun processElement2(json: ObjectNode, ctx: Context, out: Collector<Row>) {
                        // do nothing
                    }
                }).returns(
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

        outDataStream.transformation.name = runlet.name
        outDataStream.parallelism = runlet.parallelism

        return mapOf("mapLambda" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
