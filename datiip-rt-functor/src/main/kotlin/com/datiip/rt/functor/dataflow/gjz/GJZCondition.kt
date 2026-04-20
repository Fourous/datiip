package com.datiip.rt.functor.dataflow.gjz

import com.datiip.rt.functor.dataflow.inout.AreaConditionParser
import com.datiip.rt.functor.dataflow.inout.CgiArea
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode


/**
 * created by YuKang Hu on 2020/7/29
 */
class GJZCondition(
    areaList: ArrayNode,
    keywords: ArrayNode,
    //是否区域预警
    var areabk: Boolean,
    //事件发生地
    eventOccurAreas: String?,
    //资源协议类型
    protocolType: String?
) {
    var cgiAreas: List<CgiArea> = listOf()
    val matchers: MutableList<KeywordMatcher> = mutableListOf()
    var eventOccurAreas: List<String>? = listOf()
    var protocolTypes: List<String>? = listOf()
    var valid = true

    fun hasEventOccurAreas(): Boolean {
        return eventOccurAreas != null && eventOccurAreas!!.isNotEmpty()
    }

    fun hasProtocolType(): Boolean {
        return protocolTypes != null && protocolTypes!!.isNotEmpty()
    }

    init {
        val keywordList = keywords.map { (it as TextNode).textValue() }
        for (keyword in keywordList) {
            val formatter = KeywordMatcherImpl(keyword)
            matchers.add(formatter)
            if (!formatter.isValid()) {
                valid = false
            }
        }
        this.cgiAreas = areaList.map { AreaConditionParser.getCgiAreaFromNode(it) }.toList()
        this.eventOccurAreas = eventOccurAreas!!.split(",").toList()
        this.protocolTypes = protocolType!!.split(",").toList()
    }
}
