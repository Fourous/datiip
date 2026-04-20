package com.datiip.rt.functor.dataflow.rlmd

import com.datiip.rt.functor.dataflow.inout.BaseArea
import com.datiip.rt.functor.dataflow.inout.Bounds
import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import com.datiip.rt.functor.dataflow.inout.MapUtil

/**
 * created by ZhiHui Liu on 2020/8/10
 */
class RLMDArea : BaseArea {
    private var coords: List<Coord>
    private var bounds: Bounds
    private var cgis: Set<Cgi>

    constructor(areaId: String, coords: List<Coord>, cgis: Set<Cgi>) : super(areaId!!) {
        this.coords = coords
        this.cgis = cgis
        this.bounds = MapUtil.getPolygonBounds(coords)
    }

    fun isInArea(cgi: Cgi?): Boolean {
        return cgis!!.contains(cgi)
    }

    fun isInArea(coord: Coord): Boolean {
        return bounds!!.containsPoint(coord!!) && MapUtil.containsPoint(coords, coord)
    }

}
