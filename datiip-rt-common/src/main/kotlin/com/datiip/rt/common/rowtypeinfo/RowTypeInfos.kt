package com.datiip.rt.common.rowtypeinfo

import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.types.Row

/**
 * row解析工具类
 *
 * created by Xiao Zeng on 2020/9/23
 */
object RowTypeInfos {
    /**
     * 分流模型输出的数据格式
     */
    val rtSourceTypeInfo = RowTypeInfo(
        arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING),
        arrayOf("tableName", "modelID", "missionID", "tableData")
    )

    /**
     * 原始数据的格式
     */
    val originTypeInfo = RowTypeInfo(
        arrayOf(Types.STRING, Types.STRING),
        arrayOf("tableName", "tableData")
    )

    /**
     * rtw_result的输入、输出格式
     */
    val rtResultTypeInfo = RowTypeInfo(
        arrayOf(
            Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING
        ),
        arrayOf(
            "tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "recallDescribe"
        )
    )

    private val rtSourceTypeInfoFieldNames = rtSourceTypeInfo.fieldNames
    private val rtSourceTypeInfoIndex = rtSourceTypeInfoFieldNames.map {
        it to rtSourceTypeInfoFieldNames.indexOf(it)
    }.toMap()

    private val originTypeInfoFieldNames = originTypeInfo.fieldNames
    private val originTypeInfoIndex = originTypeInfoFieldNames.map {
        it to originTypeInfoFieldNames.indexOf(it)
    }.toMap()

    private val rtResultTypeInfoFieldNames = rtResultTypeInfo.fieldNames
    private val rtResultTypeInfoIndex = rtResultTypeInfoFieldNames.map {
        it to rtResultTypeInfoFieldNames.indexOf(it)
    }.toMap()

    /**
     * 解析row数据
     * 仅支持原始数据格式、分流数据格式、rtw_result格式，对于其他格式将会出现异常
     *
     * @param data 待解析的row数据
     */
    fun parse(data: Row): StreamData {
        return when (data.arity) {
            2 -> {
                val tableNameIndex = originTypeInfoIndex["tableName"] ?: throw IllegalArgumentException("")
                val tableDataIndex = originTypeInfoIndex["tableData"] ?: throw IllegalArgumentException("")
                val tableName = data.getField(tableNameIndex) as String
                val tableData = data.getField(tableDataIndex) as String
                StreamData(tableName, tableData)
            }
            4 -> {
                val tableNameIndex = rtSourceTypeInfoIndex["tableName"] ?: throw IllegalArgumentException("")
                val tableDataIndex = rtSourceTypeInfoIndex["tableData"] ?: throw IllegalArgumentException("")
                val modelIDIndex = rtSourceTypeInfoIndex["modelID"] ?: throw IllegalArgumentException("")
                val missionIDIndex = rtSourceTypeInfoIndex["missionID"] ?: throw IllegalArgumentException("")
                val tableName = data.getField(tableNameIndex) as String
                val tableData = data.getField(tableDataIndex) as String
                val modelID = data.getField(modelIDIndex) as String
                val missionID = data.getField(missionIDIndex) as String
                StreamData(tableName, tableData, modelID, missionID)
            }
            7 -> {
                val tableNameIndex = rtResultTypeInfoIndex["tableName"] ?: throw IllegalArgumentException("")
                val tableDataIndex = rtResultTypeInfoIndex["tableData"] ?: throw IllegalArgumentException("")
                val modelIDIndex = rtResultTypeInfoIndex["modelID"] ?: throw IllegalArgumentException("")
                val missionIDIndex = rtResultTypeInfoIndex["missionID"] ?: throw IllegalArgumentException("")
                val resultTableNameIndex = rtResultTypeInfoIndex["resultTableName"]
                    ?: throw IllegalArgumentException("")
                val resultDataIndex = rtResultTypeInfoIndex["resultData"] ?: throw IllegalArgumentException("")
                val recallIndex = rtResultTypeInfoIndex["recallDescribe"] ?: throw IllegalArgumentException("")
                val tableName = data.getField(tableNameIndex) as String
                val tableData = data.getField(tableDataIndex) as String
                val modelID = data.getField(modelIDIndex) as String
                val missionID = data.getField(missionIDIndex) as String
                val resultTableName = data.getField(resultTableNameIndex) as String
                val resultData = data.getField(resultDataIndex) as Row
                val recallDescribe = data.getField(recallIndex) as String
                StreamData(tableName, tableData, modelID, missionID, resultTableName, resultData, recallDescribe)
            }
            else -> throw RuntimeException("unresolvable data Row.")
        }
    }
}
