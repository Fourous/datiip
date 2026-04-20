package com.datiip.rt.common.rowtypeinfo

import org.apache.flink.types.Row

/**
 * created by Xiao Zeng on 2020/9/23
 */
data class StreamData(
    // 资源唯一标识
    val tableName: String,
    // 原始的数据
    val tableData: String,
    // 模型ID
    val modelID: String = "",
    // 任务ID
    val missionID: String = "",
    // 结果表名
    val resultTableName: String = "",
    // 结果数据
    val resultData: Row = Row(0),
    // 回溯描述
    val recallDescribe: String = ""
)
