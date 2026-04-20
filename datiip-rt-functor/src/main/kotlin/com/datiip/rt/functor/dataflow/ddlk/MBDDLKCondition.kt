package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Coord
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.commons.lang3.StringUtils


/**
 * created by YuKang Hu on 2020/7/20
 */
class MBDDLKCondition(
    var destpos: ArrayNode,
    var alarmdistance: String,
    var arrived: Int,
    var left: Int,
    var dcfilter: String,
    var areacode: String,
    var provincecode: String,
    var district: String,
    var destpostype: String?
) {
    var destination: IMBDDLKDestination

    //true 目的地到达(destpostype为空时或为1表示到达) ，false 目的地离开(destpostype节点配置其他值时表示离开)
    var arriveLeaveType: ArriveLeaveEnum = ArriveLeaveEnum.Arrive
    var filterArriveLeaveBegin: Boolean = false//处理布控时目标已到达或已离开的推送预警的开关逻辑
    var dcFilterProvince: String = ""//设置过滤该省份的dc数据

    init {
        //获取到达或离开标记
        handleArriveOrLeaveFlag()
        val lon: Double = (destpos["lon"] as TextNode).textValue().toDouble()
        val lat: Double = (destpos["lat"] as TextNode).textValue().toDouble()
        val coord = Coord(lon, lat)
        val distance: Double = alarmdistance.toDouble()
        destination = MBDDLKDestination(coord, distance)

        if (arriveLeaveType === ArriveLeaveEnum.Arrive && arrived == 0) { //0:不预警,1:预警
            filterArriveLeaveBegin = true //当到达且布控时目标已到达的不预警
        }
        if (arriveLeaveType === ArriveLeaveEnum.Leave && left == 1) { //0:不预警,1:预警
            filterArriveLeaveBegin = true //离开且布控时目标已经离开的推送预警
        }

        if (StringUtils.isNotEmpty(dcfilter)) {
            dcFilterProvince = StringUtils.trim(dcfilter)
        }

        when {
            StringUtils.isNotEmpty(areacode) -> {
                destination = City(areacode)
            }
            StringUtils.isNotEmpty(provincecode) -> {
                destination = Province(provincecode)
            }
            StringUtils.isNotEmpty(district) -> {
                destination = District(district)
            }
        }
    }

    private fun handleArriveOrLeaveFlag() {
        if (destpostype != null) {
            val typeText: String = destpostype as String
            //山东安保布控很多到达离开目标预警，兼容arrive和1为到达预警，其他为离开预警
            arriveLeaveType = if ("1" == typeText || "arrive" == typeText.toLowerCase()) {
                ArriveLeaveEnum.Arrive
            } else {
                ArriveLeaveEnum.Leave
            }
        }
    }

}
