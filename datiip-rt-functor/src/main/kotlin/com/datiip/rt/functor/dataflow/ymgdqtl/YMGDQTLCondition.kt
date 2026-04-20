package com.datiip.rt.functor.dataflow.ymgdqtl

import com.datiip.rt.functor.dataflow.inout.AreaConditionParser
import com.datiip.rt.functor.dataflow.inout.CgiArea
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode


/**
 * created by YuKang Hu on 2020/8/4
 */
class YMGDQTLCondition(
    areaList: ArrayNode?,
    val areainfo: String?,
    val areabk: Boolean,
    val bkNumsAndArea: ArrayNode?
) {
    var areas: List<CgiArea> = listOf()
    var areainfoSet: MutableSet<String> = mutableSetOf()
    var userNumsAndArea: MutableMap<String,List<String>> = mutableMapOf()
    init {
        areas = areaList?.map { AreaConditionParser.getCgiAreaFromNode(it) }?.toList() ?: emptyList()
        areainfoSet = if (areainfo != null) {
            val list = areainfo.split(",")
            val areaSet = mutableSetOf<String>()
            for (s in list) {
                areaSet.add(s)
            }
            areaSet
        } else {
            emptySet<String>() as MutableSet<String>
        }
        bkNumsAndArea!!.forEach {
            val num = (it["num"] as TextNode).textValue()
            val areas = (it["area"] as ArrayNode).map { it1 -> (it1 as TextNode).textValue() }
            userNumsAndArea[num] = areas
        }
    }
}
