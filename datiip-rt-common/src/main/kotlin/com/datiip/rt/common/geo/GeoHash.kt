/*******************************************************************************
 * Copyright (c) 2019. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.geo

import org.slf4j.LoggerFactory


/**
 * Created by zhangyw
 *
 * 地理网络计算工具
 */
object GeoHash {
    private val digits: Array<Char> = arrayOf('0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'b', 'c',
        'd', 'e', 'f', 'g', 'h', 'j', 'k', 'm', 'n', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z')
    private val bits: Array<Int> = arrayOf(16, 8, 4, 2, 1)
    private val logger = LoggerFactory.getLogger(this::class.java.name)

    /**
     * 判断经纬度是否合法
     *
     * 必须是WGS84坐标系的经纬度
     *
     * @param latitude 纬度
     * @param longitude 经度
     * @return 合法返回true，不合法返回false
     */
    @JvmStatic
    fun verify(latitude: Double, longitude: Double) =
        (latitude > -90.0) && (latitude < 90.0) && (longitude > -180.0) && (longitude < 180.0)

    /**
     * 计算经纬度所在地理网格
     *
     * 必须是WGS84坐标系经纬度
     *
     * @param latitude 纬度
     * @param longitude 经度
     * @param precision 网格精度，默认为7
     * @return 地理网络字符串，经纬度不合法则返回空串
     */
    @JvmStatic
    fun encode(latitude: Double, longitude: Double, precision: Int = 7): String {
        if (!verify(latitude, longitude)) {
            //logger.logWarn { "geohash encode failed, ($longitude, $latitude) not correct geographic position" }
            return ""
        }

        val latInterval: Array<Double> = arrayOf(-90.0, 90.0)
        val lonInterval: Array<Double> = arrayOf(-180.0, 180.0)
        var geohash = ""
        var bit = 0
        var ch = 0
        var even = true
        var mid: Double
        while (geohash.length < precision) {
            if (even) {
                mid = (lonInterval[0] + lonInterval[1]) / 2.0
                if (longitude > mid) {
                    ch = ch or bits[bit]
                    lonInterval[0] = mid
                } else {
                    lonInterval[1] = mid
                }
            } else {
                mid = (latInterval[0] + latInterval[1]) / 2.0
                if (latitude > mid) {
                    ch = ch or bits[bit]
                    latInterval[0] = mid
                } else {
                    latInterval[1] = mid
                }
            }
            even = !even

            if (bit < 4) {
                bit += 1
            } else {
                geohash += digits[ch]
                bit = 0
                ch = 0
            }
        }

        return geohash
    }
}
