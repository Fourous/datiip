package com.datiip.rt.functor.dataflow.ntqy

import com.datiip.rt.functor.dataflow.inout.BaseArea
import com.datiip.rt.functor.dataflow.inout.Bounds
import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import com.datiip.rt.functor.dataflow.inout.MapUtil


class NTQYArea(
    areaId: String,
    private var coords: List<Coord>,
    private var cgis: Set<Cgi>
) : BaseArea(areaId) {

    private var bounds: Bounds = MapUtil.getPolygonBounds(coords)

    fun isInArea(cgi: Cgi): Boolean {
        return cgis.contains(cgi)
    }

    fun isInArea(coord: Coord): Boolean {
        return bounds.containsPoint(coord) && MapUtil.containsPoint(coords, coord)
    }

}
