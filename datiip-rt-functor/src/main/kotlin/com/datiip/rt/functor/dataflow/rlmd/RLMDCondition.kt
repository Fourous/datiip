package com.datiip.rt.functor.dataflow.rlmd

import com.datiip.rt.functor.dataflow.inout.AreaConditionParser.getCgisFromNode
import com.datiip.rt.functor.dataflow.inout.AreaConditionParser.getCoordsFromNode
import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ArrayNode

/**
 * created by ZhiHui Liu on 2020/8/10
 */
class RLMDCondition(
    var arealist: ArrayNode
) {
    var areas: List<RLMDArea> = listOf()

    init {
        areas = arealist["area"].map { getRLMDAreaFromNode(it) }.toList()
    }

    fun getRLMDAreaFromNode(node: JsonNode): RLMDArea {
        var areaID: String = node["areaid"].asText()
        var coreCoords: List<Coord> = getCoordsFromNode(node["border"])
        var coreCgis: Set<Cgi> = getCgisFromNode(node["locations"])
        return RLMDArea(areaID, coreCoords, coreCgis)
    }
}
