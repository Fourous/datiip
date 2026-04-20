package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Coord

interface IMBDDLKDestination {
    fun isAtDestination(coord: Coord?, curArea: String): Boolean
    val type: MBDDLKType
}
