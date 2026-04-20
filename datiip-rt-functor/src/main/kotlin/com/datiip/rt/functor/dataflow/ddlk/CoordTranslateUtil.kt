/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Coord
import kotlin.math.abs
import kotlin.math.atan2
import kotlin.math.cos
import kotlin.math.sin
import kotlin.math.sqrt

/**
 * created by Xiao Zeng on 2020/6/4
 */
object CoordTranslateUtil {
    const val RANGE_LON_MAX = 137.8347
    const val RANGE_LON_MIN = 72.004
    const val RANGE_LAT_MAX = 55.8271
    const val RANGE_LAT_MIN = 0.8293
    const val jzA = 6378245.0
    const val jzEE = 0.00669342162296594323

    fun LAT_OFFSET_0(x: Double, y: Double): Double {
        return -100.0 + 2.0 * x + 3.0 * y + 0.2 * y * y + 0.1 * x * y + 0.2 * sqrt(abs(x))
    }

    fun LAT_OFFSET_1(x: Double, y: Double): Double {
        return (20.0 * sin(6.0 * x * Math.PI) + 20.0 * sin(2.0 * x * Math.PI)) * 2.0 / 3.0
    }

    fun LAT_OFFSET_2(x: Double, y: Double): Double {
        return (20.0 * sin(y * Math.PI) + 40.0 * sin(y / 3.0 * Math.PI)) * 2.0 / 3.0
    }

    fun LAT_OFFSET_3(x: Double, y: Double): Double {
        return (160.0 * sin(y / 12.0 * Math.PI) + 320 * sin(y * Math.PI / 30.0)) * 2.0 / 3.0
    }

    fun LON_OFFSET_0(x: Double, y: Double): Double {
        return 300.0 + x + 2.0 * y + 0.1 * x * x + 0.1 * x * y + 0.1 * sqrt(abs(x))
    }

    fun LON_OFFSET_1(x: Double, y: Double): Double {
        return (20.0 * sin(6.0 * x * Math.PI) + 20.0 * sin(2.0 * x * Math.PI)) * 2.0 / 3.0
    }

    fun LON_OFFSET_2(x: Double, y: Double): Double {
        return (20.0 * sin(x * Math.PI) + 40.0 * sin(x / 3.0 * Math.PI)) * 2.0 / 3.0
    }

    fun LON_OFFSET_3(x: Double, y: Double): Double {
        return (150.0 * sin(x / 12.0 * Math.PI) + 300.0 * sin(x / 30.0 * Math.PI)) * 2.0 / 3.0
    }

    /**
     * 百度地理坐标（BD-09）转换成 世界标准地理坐标（WGS-84）
     * 存在4米左右的误差
     *
     * @param lon 经度
     * @param lat 纬度
     * @return （经度，纬度）
     */
    fun bd09ToWgs84(lon: Double, lat: Double): Coord {
        val gcj02 = bd09Decrypt(lon, lat)
        return gcj02Decrypt(gcj02.longitude, gcj02.latitude)
    }

    /**
     * 中国国测距地理坐标(GCJ-02) 转换成 世界标准地理坐标(WGS-84)
     * 误差2米左右
     *
     * @param lon 经度
     * @param lat 纬度
     * @return （经度，纬度）
     */
    fun gcj02ToWgs84(lon: Double, lat: Double): Coord {
        return gcj02Decrypt(lon, lat)
    }

    fun bd09Decrypt(bdLon: Double, bdLat: Double): Coord {
        val x = bdLon - 0.0065
        val y = bdLat - 0.006
        val z = sqrt(x * x + y * y) - 0.00002 * sin(y * Math.PI)
        val theta = atan2(y, x) - 0.000003 * cos(x * Math.PI)
        return Coord(z * cos(theta), z * sin(theta))
    }

    fun gcj02Decrypt(gjLon: Double, gjLat: Double): Coord {
        if (gjLon == 0.0 || gjLat == 0.0) {
            return Coord(gjLon, gjLat)
        }
        val gPt = gcj02Encrypt(gjLon, gjLat)
        val dLon = gPt.longitude - gjLon
        val dLat = gPt.latitude - gjLat
        return Coord(gjLon - dLon, gjLat - dLat)
    }

    fun gcj02Encrypt(ggLon: Double, ggLat: Double): Coord {
        if (ggLon == 0.0 || ggLat == 0.0) {
            return Coord(ggLon, ggLat)
        }
        var dLat = transformLat(ggLon - 105.0, ggLat - 35.0)
        var dLon = transformLon(ggLon - 105.0, ggLat - 35.0)
        val radLat = ggLat / 180.0 * Math.PI
        var magic = sin(radLat)
        magic = 1 - jzEE * magic * magic
        val sqrtMagic = sqrt(magic)
        dLat = dLat * 180.0 / (jzA * (1 - jzEE) / (magic * sqrtMagic) * Math.PI)
        dLon = dLon * 180.0 / (jzA / sqrtMagic * cos(radLat) * Math.PI)
        return Coord(ggLon + dLon, ggLat + dLat)
    }

    fun transformLat(bdLon: Double, bdLat: Double): Double {
        var ret = LAT_OFFSET_0(bdLon, bdLat)
        ret += LAT_OFFSET_1(bdLon, bdLat)
        ret += LAT_OFFSET_2(bdLon, bdLat)
        ret += LAT_OFFSET_3(bdLon, bdLat)
        return ret
    }

    fun transformLon(bdLon: Double, bdLat: Double): Double {
        var ret = LON_OFFSET_0(bdLon, bdLat)
        ret += LON_OFFSET_1(bdLon, bdLat)
        ret += LON_OFFSET_2(bdLon, bdLat)
        ret += LON_OFFSET_3(bdLon, bdLat)
        return ret
    }
}
