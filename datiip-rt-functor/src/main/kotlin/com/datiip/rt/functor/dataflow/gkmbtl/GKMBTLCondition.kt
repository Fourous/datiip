package com.datiip.rt.functor.dataflow.gkmbtl

import com.datiip.rt.functor.dataflow.inout.AreaConditionParser
import com.datiip.rt.functor.dataflow.inout.CgiArea
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.commons.lang3.StringUtils
import org.apache.commons.lang3.math.NumberUtils
import java.time.LocalTime


/**
 * created by YuKang Hu on 2020/8/5
 */
class GKMBTLCondition(
    areaList: ArrayNode,
    //通联时段
    contactPeriod: String?,
    //特定人群与特定人群通联
    contactGroups: ArrayNode,
    //通联预警方式，为空时推送所有的预警信息
    contactType: String?
) {
    var areas: List<CgiArea> = listOf()
    var contactPeriod: ContactPeriod? = null
    val contactTypes: MutableSet<String> = HashSet()
    val contactGroupM: MutableMap<String,String> = hashMapOf()


    private fun validateContactPeriodFormat(from: String, to: String): Boolean {
        val fromInt = NumberUtils.toInt(from)
        val toInt = NumberUtils.toInt(to)
        return !(fromInt > 24 || fromInt < 0 || toInt > 24 || toInt < 0)
    }

    init {
        this.areas = areaList.map { AreaConditionParser.getCgiAreaFromNode(it) }.toList()
        if (StringUtils.isNotBlank(contactPeriod)) {
            val cps = contactPeriod!!.split("-").toTypedArray()
            if (cps.size == 2 && validateContactPeriodFormat(cps[0], cps[1])) {
                val from = LocalTime.of(NumberUtils.toInt(cps[0]), 0)
                val to = LocalTime.of(NumberUtils.toInt(cps[1]), 0)
                this.contactPeriod = ContactPeriod(from,to)
            }
        }
        val groups = contactGroups.map { (it as TextNode).textValue() }
        for (group in groups) {
            val list = group.split("-")
            contactGroupM[list[1]] = list[0]
        }
        if (StringUtils.isNotBlank(contactType)) {
            val gps = contactType!!.split(",").toTypedArray()
            for (str in gps) {
                if (StringUtils.isNotBlank(str)) {
                    contactTypes.add(StringUtils.trim(str))
                }
            }
        }
    }
}
