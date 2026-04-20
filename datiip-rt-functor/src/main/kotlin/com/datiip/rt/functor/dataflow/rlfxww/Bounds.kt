/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.rlfxww

import com.datiip.rt.functor.dataflow.inout.Coord
import java.io.Serializable
import kotlin.math.max
import kotlin.math.min

/**
 * created by Xiao Zeng on 2020/6/4
 */
class Bounds : Serializable {
    var left: Double
    var bottom: Double
    var right: Double
    var top: Double

    constructor(c1: Coord, c2: Coord) {
        left = min(c1.longitude, c2.longitude)
        right = max(c1.longitude, c2.longitude)
        bottom = min(c1.latitude, c2.latitude)
        top = max(c1.latitude, c2.latitude)
    }

    constructor(minx: Double, miny: Double, maxx: Double, maxy: Double) {
        left = minx
        bottom = miny
        right = maxx
        top = maxy
    }

    fun containsPoint(point: Coord): Boolean {
        return point.longitude in left..right && point.latitude in bottom..top
    }

    fun getCenter(): Coord {
        return Coord((left + right) / 2, (bottom + top) / 2)
    }
}
