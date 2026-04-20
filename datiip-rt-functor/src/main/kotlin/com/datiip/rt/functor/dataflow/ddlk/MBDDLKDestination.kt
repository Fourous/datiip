package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Coord


class MBDDLKDestination(var destinationPoint: Coord, var distance: Double) : IMBDDLKDestination {
    override fun isAtDestination(coord: Coord?, curArea: String): Boolean {
        val currentDistance = MapUtil.getRealDistance(coord!!, destinationPoint) / 1000
        return currentDistance < distance
    }

    override val type: MBDDLKType = MBDDLKType.Destination

}


