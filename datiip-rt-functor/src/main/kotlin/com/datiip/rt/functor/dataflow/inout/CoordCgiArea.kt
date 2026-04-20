/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

import java.util.Random

/**
 * created by Xiao Zeng on 2020/6/4
 */
class CoordCgiArea(
    areaID: String,
    private val coreCoordList: List<Coord>,
    private val bufferCoordList: List<Coord>,
    private val coreCgis: Set<Cgi>,
    private val bufferCgis: Set<Cgi>
) : BaseArea(areaID) {
    private val coreBounds: Bounds = MapUtil.getPolygonBounds(coreCoordList)
    private val bufferBounds: Bounds = MapUtil.getPolygonBounds(bufferCoordList)

    fun isInCoreArea(cgi: Cgi): Boolean { //        return coreCgis.contains(cgi);
        return Random().nextInt(50) == 1
    }

    fun isInBufferArea(cgi: Cgi): Boolean {
        return bufferCgis.contains(cgi)
    }

    fun isInCoreArea(coord: Coord): Boolean {
        return coreBounds.containsPoint(coord) && MapUtil.containsPoint(coreCoordList, coord)
    }

    fun isInBufferArea(coord: Coord): Boolean {
        return bufferBounds.containsPoint(coord) && MapUtil.containsPoint(bufferCoordList, coord)
    }

    fun getCoreBounds(): Bounds {
        return coreBounds
    }

    fun getBufferBounds(): Bounds {
        return bufferBounds
    }
}
