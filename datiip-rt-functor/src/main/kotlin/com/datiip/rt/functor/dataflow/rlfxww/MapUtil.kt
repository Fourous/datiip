/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.rlfxww

import com.datiip.rt.functor.dataflow.inout.Coord
import kotlin.math.abs
import kotlin.math.asin
import kotlin.math.atan
import kotlin.math.atan2
import kotlin.math.cos
import kotlin.math.max
import kotlin.math.min
import kotlin.math.pow
import kotlin.math.sin
import kotlin.math.sqrt
import kotlin.math.tan

/**
 * created by Xiao Zeng on 2020/6/4
 */
object MapUtil {
    private const val EARTH_RADIUS = 6378137.0
    private const val PI = 3.14159265
    private const val DEGREE_SPAN = 24901 * 1609 / 360.0 //1度经度的距离

    /**
     * 获取多边形的边界范围
     *
     * @param pointList
     * @return
     */
    fun getPolygonBounds(pointList: List<Coord>): Bounds {
        val coords = getPolygonBoundCoods(pointList)
        return Bounds(coords[0], coords[1])
    }

    /**
     * 获取多边形的边界范围
     *
     * @param points
     * @return
     */
    fun getPolygonBoundCoods(points: List<Coord>): Array<Coord> {
        val coords = arrayOf<Coord>()
        var minx = 180.0
        var miny = 90.0
        var maxx = 0.0
        var maxy = 0.0
        for (point in points) {
            if (point.longitude < minx) {
                minx = point.longitude
            }
            if (point.longitude > maxx) {
                maxx = point.longitude
            }
            if (point.latitude < miny) {
                miny = point.latitude
            }
            if (point.latitude > maxy) {
                maxy = point.latitude
            }
        }
        coords[0] = Coord(minx, miny)
        coords[1] = Coord(maxx, maxy)
        return coords
    }

    /**
     * 判断点是否在指定圆的内部，包括在边界上的情况
     *
     * @param p
     * @param point
     * @param radius
     * @return
     */
    fun containsPoint(p: Coord, point: Coord, radius: Double): Boolean {
        val dd = (point.longitude - p.longitude).pow(2.0) + (point.latitude - p.latitude).pow(2.0)
        val dis = sqrt(dd)
        return dis < radius
    }

    /**
     * 判断点是否在给定的多边形内部，包括在边界上的情况
     *
     * @param coords
     * @param point
     * @return
     */
    fun containsPoint(coords: List<Coord>, point: Coord): Boolean {
        val px: Double = point.longitude
        val py: Double = point.latitude
        val numSeg = coords.size - 1
        var x1: Double
        var y1: Double
        var x2: Double
        var y2: Double
        var cx: Double
        var crosses = 0
        for (i in 0 until numSeg) {
            val start = coords[i]
            x1 = start.longitude
            y1 = start.latitude
            val end = coords[i + 1]
            x2 = end.longitude
            y2 = end.latitude
            if (y1 == y2) { // horizontal edge
                if (py == y1) { // point on horizontal line
                    if (x1 <= x2 && px >= x1 && px <= x2 ||  // right or vert
                        x1 >= x2 && px <= x1 && px >= x2) { // left or vert
// point on edge
                        crosses = -1
                        break
                    }
                }
                // ignore other horizontal edges
                continue
            }
            cx = getX(py, x1, y1, x2, y2)
            if (cx == px) { // point on line
                if (y1 < y2 && py >= y1 && py <= y2 ||  // upward
                    y1 > y2 && py <= y1 && py >= y2) { // downward
// point on edge
                    crosses = -1
                    break
                }
            }
            if (cx <= px) { // no crossing to the right
                continue
            }
            if (x1 != x2 && (cx < min(x1, x2) || cx > max(x1, x2))) { // no crossing
                continue
            }
            if (y1 < y2 && py >= y1 && py < y2 ||  // upward
                y1 > y2 && py < y1 && py >= y2) { // downward
                ++crosses
            }
        }
        return crosses % 2 != 0
    }

    private fun getX(y: Double, x1: Double, y1: Double, x2: Double, y2: Double): Double {
        return ((x1 - x2) * y + (x2 * y1 - x1 * y2)) / (y1 - y2)
    }

    /**
     * 平行赤道方向的距离转换成经度差(1米=多少度的经度差)
     *
     * @param myDistance
     * @param latitude
     * @return
     */
    fun toLongitude(myDistance: Double, latitude: Double): Double {
        val geneLon = caculateGeneLon(latitude)
        return myDistance * geneLon
    }

    /**
     * 垂直赤道方向的距离转换成纬度差(1米=多少度的纬度差)
     *
     * @param myDistance
     * @param latitude
     * @return
     */
    fun toLatitude(myDistance: Double, latitude: Double): Double {
        val geneLat = caculateGeneLat(latitude)
        return myDistance * geneLat
    }

    /**
     * 获取给定维度处的米与经度差的换算比例
     *
     * @param centerLat 维度
     * @return
     */
    fun caculateGeneLon(centerLat: Double): Double { //公式：每1000米 = 1/(111.413cosφ-0.094cos3φ) 度
        val g = centerLat / 180 * Math.PI
        val gene = 1 / (111.413 * cos(g) - 0.094 * cos(3 * g))
        return gene / 1000
    }

    /**
     * 获取给定维度处的米与维度差的换算比例
     *
     * @param centerLat 维度
     * @return
     */
    fun caculateGeneLat(centerLat: Double): Double { //公式：每1000米 = 1/(111.133-0.559cos2φ) 度
        val g = centerLat / 180 * Math.PI
        val gene = 1 / (111.133 - 0.559 * cos(2 * g))
        return gene / 1000
    }

    /**
     * 计算距离的平方，以坐标单位为单位
     *
     * @param p1
     * @param p2
     * @return
     */
    fun getDistance(p1: Coord, p2: Coord): Double {
        return (p2.longitude - p1.longitude).pow(2.0) + (p2.latitude - p1.latitude).pow(2.0)
    }

    /**
     * 计算两点之间的真实距离。以米为单位
     *
     * @param p1
     * @param p2
     * @return
     */
    fun getRealDistance(p1: Coord, p2: Coord): Double {
        val radLat1 = rad(p1.latitude)
        val radLat2 = rad(p2.latitude)
        val a = radLat1 - radLat2
        val b = rad(p1.longitude) - rad(p2.longitude)
        var s = 2 * asin(sqrt(sin(a / 2).pow(2.0) +
            cos(radLat1) * cos(radLat2) * sin(b / 2).pow(2.0)))
        s *= EARTH_RADIUS
        return s
    }

    /**
     * 计算一个点到另外两点构成的直线的最短距离
     *
     * @param curveStart 构成直线的一个点
     * @param curveEnd   构成直线的另一个点
     * @param point      目标点
     * @return 最短直线距离，单位为米
     */
    fun getShortDistanceFromPointToCurve(curveStart: Coord, curveEnd: Coord, point: Coord): Double {
        val distance1 = getRealDistance(curveStart, curveEnd)
        val distance2 = getRealDistance(curveStart, point)
        val distance3 = getRealDistance(curveEnd, point)
        val cosA = (distance1.pow(2.0) + distance3.pow(2.0) - distance2.pow(2.0)) / (2 * distance1 * distance3)
        val sinA = sqrt(1 - cosA * cosA)
        val result = distance3 * sinA
        return abs(result)
    }

    /**
     * 计算两点间地理距离,以米为单位
     *
     * @param p1
     * @param p2
     * @return 两点间距, 以米为单位
     */
    fun CalculateDistance2(p1: Coord, p2: Coord): Double {
        val a = 6378137.0
        val b = 6356752.3142
        val f = 1 / 298.257223563
        val L = rad(p2.longitude - p1.longitude)
        val U1 = atan((1 - f) * tan(rad(p1.latitude)))
        val U2 = atan((1 - f) * tan(rad(p2.latitude)))
        val sinU1 = sin(U1)
        val cosU1 = cos(U1)
        val sinU2 = sin(U2)
        val cosU2 = cos(U2)
        var lambda = L
        var lambdaP = 2 * Math.PI
        var iterLimit = 20.0
        var sinSigma = 0.0
        var cosSigma = 0.0
        var sigma = 0.0
        var alpha: Double
        var cosSqAlpha = 0.0
        var cos2SigmaM = 0.0
        while (abs(lambda - lambdaP) > 1e-12 && --iterLimit > 0) {
            val sinLambda = sin(lambda)
            val cosLambda = cos(lambda)
            sinSigma = sqrt(cosU2 * sinLambda * (cosU2 * sinLambda) + (cosU1 * sinU2 - sinU1 * cosU2 * cosLambda) * (cosU1 * sinU2 - sinU1 * cosU2 * cosLambda))
            if (sinSigma == 0.0) {
                return 0.0
            }
            cosSigma = sinU1 * sinU2 + cosU1 * cosU2 * cosLambda
            sigma = atan2(sinSigma, cosSigma)
            alpha = asin(cosU1 * cosU2 * sinLambda / sinSigma)
            cosSqAlpha = cos(alpha) * cos(alpha)
            cos2SigmaM = cosSigma - 2 * sinU1 * sinU2 / cosSqAlpha
            val C = f / 16 * cosSqAlpha * (4 + f * (4 - 3 * cosSqAlpha))
            lambdaP = lambda
            lambda = L + (1 - C) * f * sin(alpha) *
                (sigma + C * sinSigma * (cos2SigmaM + C * cosSigma * (-1 + 2 * cos2SigmaM * cos2SigmaM)))
        }
        if (iterLimit == 0.0) {
            return Double.NaN
        }
        val uSq = cosSqAlpha * (a * a - b * b) / (b * b)
        val A = 1 + uSq / 16384 * (4096 + uSq * (-768 + uSq * (320 - 175 * uSq)))
        val B = uSq / 1024 * (256 + uSq * (-128 + uSq * (74 - 47 * uSq)))
        val deltaSigma = B * sinSigma * (cos2SigmaM + B / 4 * (cosSigma * (-1 + 2 * cos2SigmaM * cos2SigmaM) -
            B / 6 * cos2SigmaM * (-3 + 4 * sinSigma * sinSigma) * (-3 + 4 * cos2SigmaM * cos2SigmaM)))
        return b * A * (sigma - deltaSigma)
    }

    /**
     * 将给点坐标点数组倒序排列
     *
     * @param coords
     * @return
     */
    fun reverseArray(coords: Array<Coord>): Array<Coord> {
        val points = arrayOf<Coord>()
        val n = coords.size
        for (i in 0 until n) {
            points[i] = coords[n - 1 - i]
        }
        return points
    }

    /**
     * 角度转换为弧度
     *
     * @param d
     * @return
     */
    private fun rad(d: Double): Double {
        return d * Math.PI / 180.0
    }

    fun calculateSpeed(vararg coordTimes: CoordTime): Double {
        var sum_lon = 0.0
        var sum_lat = 0.0
        var sum_t: Long = 0
        val n = coordTimes.size
        for (ct in coordTimes) {
            val t = ct.t.toDouble()
            sum_lon += ct.lon
            sum_lat += ct.lat
            sum_t += t.toLong()
        }
        val avg_lon = sum_lon / n
        val avg_lat = sum_lat / n
        val avg_t = sum_t / n
        var sum_delta_lon_t = 0.0
        var sum_delta_lat_t = 0.0
        var sum_delta_t_t = 0.0
        for (ct in coordTimes) {
            val t = ct.t.toDouble()
            sum_delta_lon_t += (ct.lon - avg_lon) * (t - avg_t)
            sum_delta_lat_t += (ct.lat - avg_lat) * (t - avg_t)
            sum_delta_t_t += (t - avg_t) * (t - avg_t)
        }
        val v_lon = sum_delta_lon_t / sum_delta_t_t
        val v_lat = sum_delta_lat_t / sum_delta_t_t
        val v_lon_meters = v_lon / caculateGeneLon(avg_lat)
        val v_lat_meters = v_lat / caculateGeneLat(avg_lat)
        return sqrt(v_lon_meters * v_lon_meters + v_lat_meters * v_lat_meters)
    }

    /**
     * 计算圆域的坐标范围
     * @param point 圆点
     * @param radius 半径
     * @return
     */
    fun getCircleBound(point: Coord, radius: Double): Bounds {
        val radiusLat = radius / DEGREE_SPAN
        val minLat: Double = point.latitude - radiusLat
        val maxLat: Double = point.latitude + radiusLat
        val mpdLon = DEGREE_SPAN * cos(point.latitude * (PI / 180.0))
        val radiusLon = radius / mpdLon
        val minLon: Double = point.longitude - radiusLon
        val maxLon: Double = point.longitude + radiusLon
        return Bounds(minLon, minLat, maxLon, maxLat)
    }

    class CoordTime(var lon: Double, var lat: Double, var t: Long)
}
