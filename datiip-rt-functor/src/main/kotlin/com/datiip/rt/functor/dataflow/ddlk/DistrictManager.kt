package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Coord
import java.util.HashMap
import java.util.HashSet


class DistrictManager {
    @Volatile
    private var districtManager: DistrictManager? = null

    //cityCode -> CityVo
    private val cityMap: MutableMap<String, CityVo> = HashMap<String, CityVo>()

    //homearea->city code detail
    private var cityCodeMap: Map<String, CityCode>? = null

    //districtId -> DistrictVo
    private val districtMap: MutableMap<String?, DistrictVo> = HashMap()

    //cityCode -> Set<DistrictVo>
    private val cityDistrictMap: MutableMap<String, MutableSet<DistrictVo>> = HashMap()

    private fun DistrictManager() { //init city map
        cityMap.putAll(DistrictDao.instance.findAllCities()!!)
        cityCodeMap = DistrictDao.instance.findAllCityCodes()
        //init district map
        districtMap.putAll(DistrictDao.instance.findDistrictsByProvinceCode(GlobalConstants.SYSTEM.SYS_PROVINCE))
        for ((_, vo) in districtMap) {
            val set = cityDistrictMap.computeIfAbsent(vo.areaCode!!) { HashSet() }
            set.add(vo)
        }
    }

    fun getDistrictVo(areaCode: String?, longitude: Double, latitude: Double): DistrictVo? {
        return getDistrictVo(areaCode, Coord(longitude, latitude))
    }

    fun getDistrictVo(areaCode: String?, coord: Coord?): DistrictVo? {
        val set = cityDistrictMap[areaCode] ?: return null
        for (vo in set) {
            if (vo.rectBound?.containsPoint(coord!!)!! && MapUtil.containsPoint(vo.pointList!!, coord!!)) {
                return vo
            }
        }
        return null
    }

    fun getProvinceByCityCode(curArea: String): String {
        var vo = getCityVo(curArea)
        return vo?.toString() ?: vo?.provinceCode.toString()
    }

    fun getCityVo(cityCode: String?): CityVo? {
        return cityMap[cityCode]
    }

    fun getCityCode(cityCode: String?): CityCode? {
        return cityCodeMap?.get(cityCode)
    }

    companion object {
        val instance = DistrictManager()
    }
}


