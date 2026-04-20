package com.datiip.rt.functor.dataflow.rlfxww

import com.datiip.rt.functor.dataflow.inout.BaseArea
import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord


class RLFXWWArea : BaseArea {
    var radius: Double
    private var center: Coord
    private var cgis: Set<Cgi>
    private var coords: List<Coord>
    private var coreBounds: Bounds
    private var extendedBounds: Bounds

    constructor(areaId: String?, coords: List<Coord>, cgis: Set<Cgi>, center: Coord) : super(areaId!!) {
        this.cgis = cgis
        this.center = center
        this.coords = coords
        radius = getMaxDistance(coords, center)
        coreBounds = MapUtil.getPolygonBounds(coords)
        extendedBounds = MapUtil.getCircleBound(center, radius)
    }

    constructor(areaId: String?, coords: List<Coord>, cgis: Set<Cgi>) : super(areaId!!) {
        this.cgis = cgis
        this.coords = coords
        coreBounds = MapUtil.getPolygonBounds(coords)
        center = coreBounds.getCenter()
        radius = getMaxDistance(coords, center)
        extendedBounds = MapUtil.getCircleBound(center, radius)
    }

    fun getCenter(): Coord {
        return center
    }

    fun getCgis(): Set<Cgi> {
        return cgis
    }

    fun isInArea(cgi: Cgi?): Boolean {
        return cgis.contains(cgi)
    }

    fun isInCoreArea(coord: Coord): Boolean {
        return coreBounds.containsPoint(coord) && MapUtil.containsPoint(coords, coord)
    }

    fun isInExtendedArea(coord: Coord): Boolean {
        return extendedBounds.containsPoint(coord) && MapUtil.containsPoint(coord, center, radius)
    }

    fun getCoreBounds(): Bounds {
        return coreBounds
    }

    fun getExtendedBounds(): Bounds {
        return extendedBounds
    }

    private fun getMaxDistance(points: List<Coord>, center: Coord): Double {
        var maxDistance = 0.0
        for (point in points) {
            val distance: Double = MapUtil.getRealDistance(center, point)
            if (distance > maxDistance) {
                maxDistance = distance
            }
        }
        return maxDistance
    }
}
