package com.datiip.rt.functor.dataflow.zdrpftl

import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode
import java.util.concurrent.TimeUnit

/**
 * created by YuKang Hu on 2020/8/11
 */
class PFTLCondition(
    windowSize: String,
    timeUnit: String,
    cnt: String,
    resources: ArrayNode
) {
    var cnt = 0 //通联次数
    var windowSize = 0L //通联时间
    var timeUnit = TimeUnit.MILLISECONDS //毫秒
    val tableNameMarkM: MutableMap<String,String> = mutableMapOf()
    val tableNameSidM: MutableMap<String,String> = mutableMapOf()
    init {
        this.windowSize = windowSize.toLong()
        this.timeUnit = TimeUnit.valueOf(timeUnit)
        this.cnt = cnt.toInt()
        resources.forEach {
            val tableName = (it["resourceID"] as TextNode).textValue()
            val markColumn = (it["markColumn"] as TextNode).textValue()
            val sidColumn = (it["sidColumn"] as TextNode).textValue()
            tableNameMarkM[tableName] = markColumn
            tableNameSidM[tableName] = sidColumn
        }
    }
}
