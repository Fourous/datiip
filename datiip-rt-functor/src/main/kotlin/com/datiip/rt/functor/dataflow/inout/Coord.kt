/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

import java.io.Serializable
import kotlin.math.roundToInt

/**
 * created by Xiao Zeng on 2020/6/4
 */
class Coord : Serializable {

    var longitude = 0.0
    var latitude = 0.0

    constructor() {}

    constructor(x: Double, y: Double) {
        longitude = x
        latitude = y
    }

    constructor(longitude: String, latitude: String) {
        try {
            this.longitude = longitude.toDouble()
            this.latitude = latitude.toDouble()
        } catch (e: NumberFormatException) {
            this.longitude = 0.0
            this.latitude = 0.0
        }
    }

    fun add(x: Double, y: Double): Coord {
        return Coord(longitude + x, latitude + y)
    }

    override fun equals(other: Any?): Boolean {
        return if (other is Coord) {
            latitude == other.latitude && longitude == other.longitude
        } else false
    }

    override fun toString(): String {
        val xs = String.format("%.5f", longitude)
        val ys = String.format("%.5f", latitude)
        return "$xs,$ys"
    }

    override fun hashCode(): Int {
        var result: Int
        var temp: Long = java.lang.Double.doubleToLongBits(longitude)
        result = (temp xor (temp ushr 32)).toInt()
        temp = java.lang.Double.doubleToLongBits(latitude)
        result = 31 * result + (temp xor (temp ushr 32)).toInt()
        return result
    }

    companion object {
        fun CoordToKvHashKey(coord: Coord): String {
            return coord.longitude.toString() + "@" + coord.latitude
        }

        fun CoordToKvValueWithPrecision(coord: Coord, precision: Int): String {
            return coord.longitude.toString() + "@" + coord.latitude + "@" + precision
        }

        fun getCoordWithPrecision(x: Double, y: Double, precision: Int): Coord {
            var x1 = x
            var y1 = y
            var p = 1
            for (i in 0 until precision) {
                p *= 10
            }
            val xInt = (x1 * p).roundToInt()
            val yInt = (y1 * p).roundToInt()
            x1 = xInt.toDouble() / p
            y1 = yInt.toDouble() / p
            return Coord(x1, y1)
        }

        fun CoordToPrecision(Coord: Coord, precision: Int): Coord {
            if (precision < 0) {
                throw Exception("CoordToPrecision: precision should be >=0! current precision: $precision")
            }
            var p1 = 1
            for (i in 0 until precision) {
                p1 *= 10
            }
            val x = Math.round(Coord.longitude * p1).toDouble() / p1
            val y = Math.round(Coord.latitude * p1).toDouble() / p1
            return Coord(x, y)
        }
    }
}

