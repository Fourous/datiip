package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Coord

class DistrictVo {
    var id: String? = null
    var code: String? = null
    var name: String? = null
    var centerX: String? = null
    var centerY: String? = null
    var areaCode: String? = null//市区编码
    var provinceCode: String? = null//省份编码
    var points: String? = null
    var pointList: List<Coord>? = null//行政区边界点
    var rectBound: Bounds? = null

    override fun equals(o: Any?): Boolean {
        if (this === o) return true
        if (o == null || javaClass != o.javaClass) return false
        val that = o as DistrictVo
        if (if (areaCode != null) areaCode != that.areaCode else that.areaCode != null) return false
        if (if (centerX != null) centerX != that.centerX else that.centerX != null) return false
        if (if (centerY != null) centerY != that.centerY else that.centerY != null) return false
        return if (id != null) id == that.id else that.id == null
    }

    override fun hashCode(): Int {
        var result = if (id != null) id.hashCode() else 0
        result = 31 * result + if (centerX != null) centerX.hashCode() else 0
        result = 31 * result + if (centerY != null) centerY.hashCode() else 0
        result = 31 * result + if (areaCode != null) areaCode.hashCode() else 0
        return result
    }
}
