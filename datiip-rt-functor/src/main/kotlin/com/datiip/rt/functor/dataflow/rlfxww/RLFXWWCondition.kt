package com.datiip.rt.functor.dataflow.rlfxww

import com.datiip.rt.functor.dataflow.inout.AreaConditionParser.getCgisFromNode
import com.datiip.rt.functor.dataflow.inout.AreaConditionParser.getCoordFromNode
import com.datiip.rt.functor.dataflow.inout.AreaConditionParser.getCoordsFromNode
import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode


/**
 * created by YuKang Hu on 2020/7/30
 */
class RLFXWWCondition(
    areaList: ArrayNode
) {
    var areas: List<RLFXWWArea> = listOf()

    private fun getRLFXWWAreaFromNode(node: JsonNode): RLFXWWArea {
        val areaId: String = (node["areaid"] as TextNode).textValue()
        val coreCgiNode: JsonNode = node["locations"]
        val coreCgis: Set<Cgi> = getCgisFromNode(coreCgiNode)
        val centerNode: JsonNode? = node["center"]
        val borderNode: JsonNode = node["border"]
        val coords: List<Coord> = getCoordsFromNode(borderNode)
        if (centerNode != null) {
            val center: Coord = getCoordFromNode(centerNode)
            return RLFXWWArea(areaId, coords, coreCgis, center)
        }
        return RLFXWWArea(areaId, coords, coreCgis)
    }

    init {
        this.areas = areaList.map(this::getRLFXWWAreaFromNode).toList()
    }
}
