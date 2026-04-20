package com.datiip.rt.functor.dataflow.ntqy

import com.datiip.rt.functor.dataflow.inout.AreaConditionParser.getCgisFromNode
import com.datiip.rt.functor.dataflow.inout.AreaConditionParser.getCoordsFromNode
import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode

/**
 * created by YuKang Hu on 2020/8/7
 */
class NTQYCondition(
    areaList: ArrayNode
) {
    var areas: List<NTQYArea> = listOf()

    private fun getNTQYAreaFromNode(node: JsonNode): NTQYArea {
        val areaId: String = (node["areaid"] as TextNode).textValue()
        val coreBorderNode: JsonNode = node["corer_border"]
        val coreCoords: List<Coord> = getCoordsFromNode(coreBorderNode)
        val coreCgiNode: JsonNode = node["core_locations"]
        val coreCgis: Set<Cgi> = getCgisFromNode(coreCgiNode)
        return NTQYArea(areaId, coreCoords, coreCgis)
    }

    init {
        this.areas = areaList.map(this::getNTQYAreaFromNode).toList()
    }
}
