package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.commons.lang3.StringUtils
import java.util.HashSet

/**
 * created by YuKang Hu on 2020/7/21
 */
class District(districtCodeString: String) : IMBDDLKDestination {
    private val districtCodes: MutableSet<String>
    override fun isAtDestination(coord: Coord?, curArea: String): Boolean {
        if (StringUtils.isEmpty(curArea) || coord == null) return false
        val vo: DistrictVo = DistrictManager.instance.getDistrictVo(curArea, coord) ?: return false
        return districtCodes.contains(vo.id)
    }

    override val type: MBDDLKType = MBDDLKType.District

    init {
        districtCodes = HashSet()
        for (districtId in districtCodeString.split(",").toTypedArray()) {
            if (StringUtils.isBlank(districtId)) {
                continue
            }
            districtCodes.add(districtId)
        }
    }
}
