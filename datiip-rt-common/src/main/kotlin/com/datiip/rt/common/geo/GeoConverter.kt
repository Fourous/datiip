/*******************************************************************************
 * Copyright (c) 2019. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.geo

/**
 * geo信息转换工具类，包含一系列的经纬度转换算法
 *
 * Created by zhangyw
 *
 * 不同投影坐标系之间经纬度转换工具类
 */
object GeoConverter {
    private const val pi: Double = 3.1415926535897932384626
    private const val a: Double = 6378245.0
    private const val ee: Double = 0.00669342162296594323

    /**
     * 地球坐标系(gps84)经纬度转火星坐标系(gcj02)经纬度
     *
     */
    @JvmStatic
    fun gps84ToGcj02(lat: Double, lon: Double): Gps {
        var dLat = transformLat(lon - 105.0, lat - 35.0)
        var dLon = transformLon(lon - 105.0, lat - 35.0)

        val radLat = lat / 180.0 * pi
        var magic = Math.sin(radLat)
        magic = 1 - ee * magic * magic
        val sqrtMagic = Math.sqrt(magic)

        dLat = dLat * 180.0 / (a * (1 - ee) / (magic * sqrtMagic) * pi)
        dLon = dLon * 180.0 / (a / sqrtMagic * Math.cos(radLat) * pi)

        val mgLat = lat + dLat
        val mgLon = lon + dLon

        return Gps(mgLat, mgLon)
    }

    /**
     * 火星坐标系(gcj02)经纬度转地球坐标系(gps84)经纬度
     *
     */
    @JvmStatic
    fun gcj02ToGps84(lat: Double, lon: Double): Gps {
        val gps = transform(lat, lon)
        val lontitude = lon * 2 - gps.lon
        val latitude = lat * 2 - gps.lat

        return Gps(latitude, lontitude)
    }

    /**
     * 火星坐标系(gcj02)经纬度转百度坐标系(bd09)经纬度
     *
     */
    @JvmStatic
    fun gcj02ToBd09(gg_lat: Double, gg_lon: Double): Gps {
        val z = Math.sqrt(gg_lon * gg_lon + gg_lat * gg_lat) + 0.00002 * Math.sin(gg_lat * pi)
        val theta = Math.atan2(gg_lat, gg_lon) + 0.000003 * Math.cos(gg_lon * pi)
        val bdLon = z * Math.cos(theta) + 0.0065
        val bdLat = z * Math.sin(theta) + 0.006

        return Gps(bdLat, bdLon)
    }

    /**
     * 百度坐标系(bd09)经纬度转火星坐标系(gcj02)经纬度
     *
     */
    @JvmStatic
    fun bd09ToGcj02(bd_lat: Double, bd_lon: Double): Gps {
        val x = bd_lon - 0.0065
        val y = bd_lat - 0.006
        val z = Math.sqrt(x * x + y * y) - 0.00002 * Math.sin(y * pi)

        val theta = Math.atan2(y, x) - 0.000003 * Math.cos(x * pi)
        val ggLon = z * Math.cos(theta)
        val ggLat = z * Math.sin(theta)

        return Gps(ggLat, ggLon)
    }

    /**
     * 百度坐标系(bd09)经纬度转地球坐标系(gps84)经纬度
     *
     */
    @JvmStatic
    fun bd09ToGps84(bd_lat: Double, bd_lon: Double): Gps {
        val gcj02 = bd09ToGcj02(bd_lat, bd_lon)
        return gcj02ToGps84(gcj02.lat, gcj02.lon)
    }

    private fun transform(lat: Double, lon: Double): Gps {
        var dLat = transformLat(lon - 105.0, lat - 35.0)
        var dLon = transformLon(lon - 105.0, lat - 35.0)

        val radLat = lat / 180.0 * pi
        var magic = Math.sin(radLat)
        magic = 1 - ee * magic * magic
        val sqrtMagic = Math.sqrt(magic)

        dLat = dLat * 180.0 / (a * (1 - ee) / (magic * sqrtMagic) * pi)
        dLon = dLon * 180.0 / (a / sqrtMagic * Math.cos(radLat) * pi)

        val mgLat = lat + dLat
        val mgLon = lon + dLon

        return Gps(mgLat, mgLon)
    }

    private fun transformLat(x: Double, y: Double): Double {
        var ret = (-100.0 + 2.0 * x + 3.0 * y + 0.2 * y * y + 0.1 * x * y + 0.2 * Math.sqrt(Math.abs(x)))
        ret += (20.0 * Math.sin(6.0 * x * pi) + 20.0 * Math.sin(2.0 * x * pi)) * 2.0 / 3.0
        ret += (20.0 * Math.sin(y * pi) + 40.0 * Math.sin(y / 3.0 * pi)) * 2.0 / 3.0
        ret += (160.0 * Math.sin(y / 12.0 * pi) + 320 * Math.sin(y * pi / 30.0)) * 2.0 / 3.0

        return ret
    }

    private fun transformLon(x: Double, y: Double): Double {
        var ret = 300.0 + x + 2.0 * y + 0.1 * x * x + 0.1 * x * y + (0.1 * Math.sqrt(Math.abs(x)))
        ret += (20.0 * Math.sin(6.0 * x * pi) + 20.0 * Math.sin(2.0 * x * pi)) * 2.0 / 3.0
        ret += (20.0 * Math.sin(x * pi) + 40.0 * Math.sin(x / 3.0 * pi)) * 2.0 / 3.0
        ret += (150.0 * Math.sin(x / 12.0 * pi) + 300.0 * Math.sin(x / 30.0 * pi)) * 2.0 / 3.0

        return ret
    }
}
