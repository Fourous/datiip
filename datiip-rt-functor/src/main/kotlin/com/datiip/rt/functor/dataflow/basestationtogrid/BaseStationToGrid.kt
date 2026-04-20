package com.datiip.rt.functor.dataflow.basestationtogrid

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.dictionary.DictionaryFactory.dictionary
import com.datiip.rt.common.geo.GeoHash
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.datafactory.DataFactoryServiceImpl
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import java.util.Arrays

/**
 * created by yukang hu on 2020/12/17
 */
class BaseStationToGrid(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size > 1) {
            throw IllegalArgumentException("fieldsSplicing functor can only have one depend.")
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

        val modelIDIndex = inputTypeInfo.getFieldIndex("modelID")
        val missionIDIndex = inputTypeInfo.getFieldIndex("missionID")

        val functor = runlet.functors[0]
        val properties = functor["properties"]
        //基站Id
        val baseStationKeys = properties["baseStationKeys"] as ArrayNode
        if (baseStationKeys.size() != 1) {
            throw IllegalArgumentException("baseStationColumns must be one elements.")
        }
        val streamConfig = baseStationKeys[0] as ObjectNode
        val keyColumns = (streamConfig["columns"] as ArrayNode).map { (it as TextNode).textValue() }
        val resourceID = (properties["bastStationResourceID"] as TextNode).textValue()
        val valueColumns = (properties["valueColumns"] as ArrayNode).map { (it as TextNode).textValue() }
        val keys = keyColumns.map { columns.indexOf(it) }
        if (keys.contains(-1)) {
            throw IllegalArgumentException("$streamName does not exists $keyColumns.")
        }

        val dataFactoryService = DataFactoryServiceImpl()
        val resource = dataFactoryService.getResource(resourceID)
        val baseStationColumns = resource.columns.map { it.name.toLowerCase() }
        val valuesIndex = valueColumns.map { baseStationColumns.indexOf(it) }
        if (valuesIndex.contains(-1)) {
            throw IllegalArgumentException("baseStation table does not exists $valueColumns.")
        }
        val keysIndex = keyColumns.map { baseStationColumns.indexOf(it) }
        if (keysIndex.contains(-1)) {
            throw IllegalArgumentException("baseStation table does not exists $keyColumns.")
        }

        val outColumns = valueColumns.map {
            val cols = columns.map {it1->
                it1.toUpperCase()
            }
            if (cols.indexOf(it.toUpperCase()) != -1) it + "1" else it
        }.toMutableList()
        outColumns.add("geohashgrid")

        //网格精度，默认为7
        val precision = (properties["precision"] as TextNode).textValue().toInt()
        val outAllColumns = mutableListOf<String>()
        outAllColumns.addAll(columns)
        outAllColumns.addAll(outColumns)

        val resultColumns = outAllColumns.toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(resultColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            resultColumns
        )
        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        val outDataStream = inFlinkStream.dataStream
            .connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {
                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    val tableName = value.getField(tableNameIndex) as String
                    val rowModelID = if (modelIDIndex != -1) value.getField(modelIDIndex) as String else thisModelID
                    val missionID = if (missionIDIndex != -1) value.getField(missionIDIndex) as String else ""
                    val tableData = value.getField(tableDataIndex) as String
                    val calculateRow = if (resultDataIndex != -1) value.getField(resultDataIndex) as Row else RowUtil.fromTableData(tableData)
                    val streamData = RowTypeInfos.parse(value)
                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "from baseStationId get longitude and latitude to geohashgrid", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }
                    val key = keys.joinToString(",") { calculateRow.getField(it) as String }
                    val dictionary = dictionary(resourceID, keyColumns,valueColumns,resource.datalake.properties,resource.tableName)

                    val dictMap = dictionary!!.dict()
                    val getColumns = if(dictMap.containsKey(key)) dictMap[key] else emptyList()

                    val lon = getColumns?.get(0) ?: ""
                    val lat = getColumns?.get(1) ?: ""
                    val longitude: Double
                    val latitude: Double
                    if (lon.isEmpty() || lat.isEmpty()) {
                        longitude = 0.0
                        latitude = 0.0
                    } else {
                        longitude = lon.toDouble()
                        latitude = lat.toDouble()
                    }
                    val resultData = Row(outAllColumns.size)
                    for (i in columns.indices) {
                        resultData.setField(i, calculateRow.getField(i))
                    }
                    val geoHashGrid = GeoHash.encode(latitude, longitude, precision)
                    for (i in valueColumns.indices){
                        resultData.setField(columns.size+i, getColumns!![i])
                    }
                    resultData.setField(outAllColumns.size-1,geoHashGrid)
                    val row = Row(7)
                    row.setField(0, tableName)
                    row.setField(1, rowModelID)
                    row.setField(2, missionID)
                    row.setField(3, tableData)
                    row.setField(4, "baseStation")
                    row.setField(5, resultData)
                    row.setField(6,newRecall)
                    out.collect(row)
                }

                override fun processElement2(p0: ObjectNode, p1: Context, p2: Collector<Row>) {
                    // do nothing
                }

            })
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
        outDataStream.transformation.name = runlet.name
        outDataStream.parallelism = runlet.parallelism

        return mapOf("baseStation" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
