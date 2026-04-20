/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.JsonNodeFactory
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.commons.lang3.math.NumberUtils

/**
 * created by Xiao Zeng on 2020/6/4
 */
object AreaConditionParser {

    fun getCgiFromNode(node: JsonNode): Cgi {
        val net: String = (node["net"] as TextNode).textValue()
        val type: String = (node["type"] as TextNode).textValue()
        val value: String = (node["value"] as TextNode).textValue()
        return Cgi(net, type, value)
    }

    fun getCoordAreaFromNode(node: JsonNode): CoordArea {
        val areaID: String = (node["areaID"] as TextNode).textValue()
        val coreCoords = getCoordsFromNode(node["corerBorder"])
        val bufferCoords = getCoordsFromNode(node["bufferBorder"])
        return CoordArea(areaID, coreCoords, bufferCoords)
    }

    fun getCoordsFromNode(node: JsonNode?): List<Coord> {
        return if (node != null) {
            val nodeList = node["coord"] as ArrayNode
            nodeList.map{getCoordFromNode(it)}.toList()
        } else {
            emptyList()
        }
    }

    fun getCgiAreaFromNode(node: JsonNode): CgiArea {
        val areaId: String = (node["areaID"] as TextNode).textValue()
        val coreCgis = getCgisFromNode(node["coreLocations"])
        val bufferCgis = getCgisFromNode(node["bufferLocations"])
        return CgiArea(areaId, coreCgis, bufferCgis)
    }

    fun getCgisFromNode(node: JsonNode?): Set<Cgi> {
        return if (node != null) {
            val nodeList = node["location"] as ArrayNode
            nodeList.map { getCgiFromNode(it) }.toSet()
        } else {
            emptySet()
        }
    }

    fun getCoordFromNode(node: JsonNode): Coord {
        val coord = Coord()
        coord.longitude = NumberUtils.toDouble((node["lon"] as TextNode).textValue())
        coord.latitude = NumberUtils.toDouble((node["lat"] as TextNode).textValue())
        return coord
    }

    fun getCoordCgiAreaFromNode(node: JsonNode): CoordCgiArea {
        val areaID: String = (node["areaID"] as TextNode).textValue()
        val coreCoords = getCoordsFromNode(node["corerBorder"])
        val bufferCoords = getCoordsFromNode(node["bufferBorder"])
        val coreCgis = getCgisFromNode(node["coreLocations"])
        val bufferCgis = getCgisFromNode(node["bufferLocations"])
        return CoordCgiArea(areaID, coreCoords, bufferCoords, coreCgis, bufferCgis)
    }

    fun arrayNode(areaList: ArrayNode): ArrayNode {
        val areaListTransform = ArrayNode(JsonNodeFactory.instance, areaList.size())
        areaList.forEach {
            val areaID = it["areaID"] as TextNode
            val coreLocations = it["coreLocations"] as ArrayNode
            val bufferLocations = it["bufferLocations"] as ArrayNode
            val coreLocation = ObjectNode(JsonNodeFactory.instance)
            coreLocation["location"] = coreLocations
            val bufferLocation = ObjectNode(JsonNodeFactory.instance)
            bufferLocation["location"] = bufferLocations
            val area = ObjectNode(JsonNodeFactory.instance)
            area["areaID"] = areaID
            area["coreLocations"] = coreLocation
            area["bufferLocations"] = bufferLocation
            areaListTransform.add(area)
        }
        return areaListTransform
    }
}
