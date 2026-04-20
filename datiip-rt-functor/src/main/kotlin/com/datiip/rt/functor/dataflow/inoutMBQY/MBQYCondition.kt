package com.datiip.rt.functor.dataflow.inoutMBQY

import com.datiip.rt.functor.dataflow.inout.AreaConditionParser
import com.datiip.rt.functor.dataflow.inout.BaseArea
import com.datiip.rt.functor.dataflow.inoutljyj.StrUtils
import com.fasterxml.jackson.databind.node.ArrayNode

/**
 * created by YuKang Hu on 2020/7/24
 */
class MBQYCondition(
    //计算算法：0-按边界计算,1-按基站计算，默认为按边界计算
    var calType: String,
    var inOutType: String,
    areaList: ArrayNode,
    var appearcity: String?
) {
    var areas: List<BaseArea> = listOf()
    val appearCities: List<String>

    private fun addAreaCoreAndBufferLocations(areaList: ArrayNode) {
        areas = if ("1" == calType) {
            areaList.map { AreaConditionParser.getCgiAreaFromNode(it) }.toList()
        } else {
            areaList.map { AreaConditionParser.getCoordAreaFromNode(it) }.toList()
        }
    }

    init {
        addAreaCoreAndBufferLocations(areaList)
        appearCities = StrUtils.splitToList(appearcity.toString(), ",")
    }
}
