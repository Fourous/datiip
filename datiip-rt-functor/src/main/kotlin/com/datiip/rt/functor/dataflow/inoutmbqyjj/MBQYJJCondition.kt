package com.datiip.rt.functor.dataflow.inoutmbqyjj

import com.datiip.rt.functor.dataflow.inout.AreaConditionParser
import com.datiip.rt.functor.dataflow.inout.CgiArea
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode


/**
 * created by YuKang Hu on 2020/7/28
 */
class MBQYJJCondition(
    gatherNum: String,
    timer: String,
    areaList: ArrayNode,
    bkNums: ArrayNode,
    resources: ArrayNode
) {
    var areas: List<CgiArea> = listOf()
    var gatherNum = 0
    var timer = 0L
    var nums: List<String> = listOf()
    val resourceIdNumM: MutableMap<String,String> = mutableMapOf()

    init {
        this.areas = areaList.map { AreaConditionParser.getCgiAreaFromNode(it) }.toList()
        this.gatherNum = gatherNum.toInt()
        this.timer = timer.toLong()*1000
        this.nums = bkNums.map { (it as TextNode).textValue() }.toList()
        resources.forEach {
            val tableName = (it["resourceID"] as TextNode).textValue()
            val targetNum = (it["targetNum"] as TextNode).textValue()
            resourceIdNumM[tableName] = targetNum
        }
    }
}
