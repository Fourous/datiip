package com.datiip.rt.functor.dataflow.ntqy

import com.datiip.rt.functor.dataflow.ddlk.RTWConstants.SEPERATOR
import com.datiip.rt.functor.dataflow.ddlk.RTWConstants.SEPERATOR_REG
import com.datiip.rt.functor.dataflow.inoutljyj.StrUtils.combineStr
import com.datiip.rt.functor.dataflow.inoutljyj.StrUtils.isEmpty


class TargetInAreaStatus {
    var net = "M"
    /**
     * 这里是系统记录的时间，应该取系统时间，单位：秒
     *
     * @return
     */
    /**
     * 这里是系统记录的时间，应该取系统时间，单位：秒
     *
     * @param value
     */
    var enterTime: Long = 0

    /**
     * 最后一次在区域内的事件时间，单位：秒
     *
     * @return
     */
    var lastTime: Long = 0
    var staytime: Long = 0
    var location = ""
    var homearea = ""
    var longtitude: String? = null
    var latitude: String? = null
    var tags: String? = null
    var msisdn: String? = null

    override fun toString(): String { //       return StrUtils.combineStr(SEPERATOR, net, enterTime, lastTime, staytime, location, homearea,Longtitude,Latitude,tags);
        return combineStr(SEPERATOR, net, enterTime, lastTime, staytime, location, homearea, longtitude!!, latitude!!, msisdn!!, tags!!) //update by liuhl
    }

    fun toObject(value: String): TargetInAreaStatus? {
        if (isEmpty(value)) return null
        val sts: Array<String> = value.split(SEPERATOR_REG).dropLastWhile { it.isEmpty() }.toTypedArray()
        val status = TargetInAreaStatus()
        status.net = sts[0]
        status.enterTime = sts[1].toLong()
        status.lastTime = sts[2].toLong()
        status.staytime = sts[3].toLong()
        status.location = sts[4]
        status.homearea = sts[5]
        if (sts.size > 6) { //added by liuhl
            status.longtitude = sts[6]
            status.latitude = sts[7]
            status.msisdn = sts[8]
            status.tags = sts[9]
            //added by liuhl finished
        }
        return status
    }

}
