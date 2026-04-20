/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

/**
 * created by Xiao Zeng on 2020/6/4
 */
class CoordArea(
    areaID: String,
    private val coreCoordList: List<Coord>,
    private val bufferCoordList: List<Coord>
) : BaseArea(areaID) {

    private val coreBounds: Bounds = MapUtil.getPolygonBounds(coreCoordList)
    private val bufferBounds: Bounds = MapUtil.getPolygonBounds(bufferCoordList)

    fun isInCoreArea(coord: Coord): Boolean {
        return coreBounds.containsPoint(coord) && MapUtil.containsPoint(coreCoordList, coord)
    }

    fun isInBufferArea(coord: Coord): Boolean {
        return bufferBounds.containsPoint(coord) && MapUtil.containsPoint(bufferCoordList, coord)
    }
}
