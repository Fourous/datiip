package com.datiip.rt.functor.dataflow.rlmd

import java.util.Objects

/**
 * created by ZhiHui Liu on 2020/8/13
 */
class RLMDSubArea {
    var areaId: String? = null
    var subAreaId: String? = null

    constructor() {}
    constructor(areaId: String?, subAreaId: String?) {
        this.areaId = areaId
        this.subAreaId = subAreaId
    }

    override fun equals(o: Any?): Boolean {
        if (this === o) return true
        if (o == null || javaClass != o.javaClass) return false
        val that = o as RLMDSubArea
        return areaId == that.areaId &&
            subAreaId == that.subAreaId
    }

    override fun hashCode(): Int {
        return Objects.hash(areaId, subAreaId)
    }
}
