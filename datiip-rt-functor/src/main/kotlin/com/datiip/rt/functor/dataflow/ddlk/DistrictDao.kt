package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.commons.lang3.math.NumberUtils
import java.util.ArrayList
import java.util.HashMap

class DistrictDao private constructor() {
    fun findAllProviceEnum(): MutableMap<String, ProvinceVo>? {
        return SqlSessionHelper.selectMap("findProviceEnumFromCar", "abbreviation")
    }

    fun findAllCities(): MutableMap<String, CityVo>? {
        return SqlSessionHelper.selectMap("findCities", "areaCode")
    }

    fun findAllCityCodes(): MutableMap<String, CityCode>? {
        return SqlSessionHelper.selectMap("findCityCodes", "cityCode")
    }

    fun findDistrictsByProvinceCode(provinceCode: String?): MutableMap<String?, DistrictVo> {
        val map: MutableMap<String?, DistrictVo> = HashMap()
        val list: MutableList<DistrictVo>? = SqlSessionHelper.selectList<DistrictVo>("findDistricts", provinceCode)
        for (vo in list!!) {
            vo.pointList = transformToPointList(vo.points!!)
            vo.rectBound = MapUtil.getPolygonBounds(vo.pointList!!)
            map[vo.id] = vo
        }
        return map
    }

    private fun transformToPointList(pointStr: String): List<Coord> { //行政区可能包含多个多边形组成
        val pointArr = pointStr.split(";").toTypedArray()
        val pointList: MutableList<Coord> = ArrayList()
        for (tempStr in pointArr) {
            val points = tempStr.split(",").toTypedArray()
            var i = 0
            while (i < points.size - 1) {
                val x = NumberUtils.toDouble(points[i])
                val y = NumberUtils.toDouble(points[i + 1])
                pointList.add(Coord(x, y))
                i += 2
            }
        }
        return pointList
    }

    companion object {
        val instance = DistrictDao()
    }
}
