package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.commons.lang3.StringUtils
import java.util.HashSet

class City(areaCodeString: String) : IMBDDLKDestination {
    private val areaCodes: MutableSet<String>
    override fun isAtDestination(coord: Coord?, curArea: String): Boolean {
        return areaCodes.contains(curArea)
    }

    override val type: MBDDLKType = MBDDLKType.City

    init {
        areaCodes = HashSet()
        for (areaCode in areaCodeString.split(",").toTypedArray()) {
            if (StringUtils.isBlank(areaCode)) {
                continue
            }
            areaCodes.add(StringUtils.trim(areaCode))
        }
    }
}
