/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

/**
 * created by Xiao Zeng on 2020/6/5
 */
object AreaStatusUtil {
    fun getAreaStatus(condition: JCZDQYCondition, cgi: Cgi, coord: Coord): AreaStatus {
        val areaStatus = AreaStatus(AreaStatus.StatusType.OUT)
        if (condition.areas.isEmpty()) {
            return areaStatus
        }
        if ("1" == condition.calType) {
            for (area in condition.areas) {
                val cgiArea = area as CgiArea
                if (cgiArea.isInCoreArea(cgi)) {
                    areaStatus.areaID = cgiArea.areaID
                    areaStatus.statusType = AreaStatus.StatusType.CORE
                    break
                }
                if (cgiArea.isInBufferArea(cgi)) {
                    areaStatus.areaID = cgiArea.areaID
                    areaStatus.statusType = AreaStatus.StatusType.BUFFER
                    break
                }
            }
        } else {
            for (area in condition.areas) {
                val coordArea = area as CoordArea
                if (coordArea.isInCoreArea(coord)) {
                    areaStatus.areaID = coordArea.areaID
                    areaStatus.statusType = AreaStatus.StatusType.CORE
                    break
                }
                if (coordArea.isInBufferArea(coord)) {
                    areaStatus.areaID = coordArea.areaID
                    areaStatus.statusType = AreaStatus.StatusType.BUFFER
                    break
                }
            }
        }
        return areaStatus
    }
}
