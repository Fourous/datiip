/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.format.DateTimeFormatter

/**
 * created by Xiao Zeng on 2020/6/4
 */
open class JCZDQYCondition(
    //计算算法：0-按边界计算,1-按基站计算，默认为按边界计算
    var calType: String,
    var inOutType: String,
    beginTime: String,
    endTime: String,
    //预警时间阀值
    var warningSpanTime: Long,
    areaList: ArrayNode,
    leaveTimes: ArrayNode?
) {

    private val dateTimeFormatter = DateTimeFormatter.ofPattern("yyyyMMddHHmm")

    var areas: List<BaseArea> = listOf()
    var beginEffectiveTime: LocalDateTime
    var endEffectiveTime: LocalDateTime
    var timeList: MutableList<JCZDQYEffectiveTime> = mutableListOf()


    fun addAreaCoreAndBufferLocations(areaList: ArrayNode) {
        areas = if ("1" == calType) {
            areaList.map { AreaConditionParser.getCgiAreaFromNode(it) }.toList()
        } else {
            areaList.map { AreaConditionParser.getCoordAreaFromNode(it) }.toList()
        }
    }

    init {
        this.beginEffectiveTime = LocalDateTime.parse(beginTime, dateTimeFormatter)
        this.endEffectiveTime = LocalDateTime.parse(endTime, dateTimeFormatter)
        addAreaCoreAndBufferLocations(areaList)
        leaveTimes?.forEach {
            // HH:mm格式
            val begin = LocalTime.parse((it["beginTime"] as TextNode).textValue())
            val end = LocalTime.parse((it["endTime"] as TextNode).textValue())
            timeList.add(JCZDQYEffectiveTime(begin, end))
        }
    }
}
