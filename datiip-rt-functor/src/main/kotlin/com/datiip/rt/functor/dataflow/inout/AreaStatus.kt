/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

/**
 * created by Xiao Zeng on 2020/6/5
 */
class AreaStatus(var statusType: StatusType) {
    var areaID: String? = null


    enum class StatusType(var status: String) {
        CORE("10"), BUFFER("20"), OUT("50");
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is AreaStatus) return false
        return if (if (areaID != null) areaID != other.areaID else other.areaID != null) false else statusType == other.statusType
    }

    override fun hashCode(): Int {
        var result = if (areaID != null) areaID.hashCode() else 0
        result = 31 * result + statusType.hashCode()
        return result
    }
}
