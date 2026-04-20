package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.commons.lang3.StringUtils
import java.util.HashSet

/**
 * created by YuKang Hu on 2020/7/21
 */
class Province(cityCodeString: String) : IMBDDLKDestination {
    private val provinceCodes: MutableSet<String>
    override fun isAtDestination(coord: Coord?, curArea: String): Boolean {
        val currentProvince: String = DistrictManager.instance.getProvinceByCityCode(curArea)
        return provinceCodes.contains(currentProvince)
    }

    override val type: MBDDLKType = MBDDLKType.Province


    init {
        provinceCodes = HashSet()
        for (cityCode in cityCodeString.split(",").toTypedArray()) {
            if (StringUtils.isBlank(cityCode)) {
                continue
            }
            val provinceCode: String = DistrictManager.instance.getProvinceByCityCode(StringUtils.trim(cityCode))
            provinceCodes.add(provinceCode)
        }
    }
}
