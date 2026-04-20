/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.commons.lang3.StringUtils
import org.apache.commons.lang3.math.NumberUtils
import org.apache.flink.types.Row
import java.util.HashMap

/**
 * created by Xiao Zeng on 2020/6/4
 */
object LocationUtils {
    private val ps4gDwMap: MutableMap<String, String?> = HashMap()
    private val numberLetterMap: MutableMap<String, String?> = HashMap()

    /**
     * 从tuple中获取eventlocation，注意对nid，sid的特殊处理
     *
     * @return
     */
    fun getCgiFromTuple(fieldValueMap: Map<String, String>): Cgi {
        val net = if (fieldValueMap.containsKey("net")) {
            netTranslate(formate4GNetToDW(fieldValueMap["net"] ?: "")) //ps4g 做特殊处理，要兼容dc,dw数据
        } else if (fieldValueMap.containsKey("IMSI")) {
            val imsi = fieldValueMap["IMSI"] ?: ""
            getNetFromImsi(imsi)
        } else {
            ""
        }
        val lac = fieldValueMap.getOrDefault("LAI", "")
        val ci = fieldValueMap.getOrDefault("CI", "")
        val nid = if ("" == ci && fieldValueMap.containsKey("NEID")) fieldValueMap["NEID"] ?: "" else ""
        val sid = if ("" == ci && fieldValueMap.containsKey("SID")) fieldValueMap["SID"] ?: "" else ""
        val cgi = Cgi()
        cgi.net = net
        cgi.lac = lac
        cgi.ci = ci
        cgi.nid = nid
        cgi.sid = sid
        return cgi
    }


    fun getCgiStrFromTuple(row: Row, columns: List<String>): String {
        val cgi: Cgi = getCgiFromTuple(row, columns)
        return cgi.toString()
    }

    /**
     * 从tuple中获取eventlocation，注意对nid，sid的特殊处理
     *
     * @return
     */
    fun getCgiFromTuple(row: Row, columns: List<String>): Cgi {
        val net = when {
            columns.contains("net") -> {
                netTranslate(formate4GNetToDW(row.getField(columns.indexOf("net")) as String)) //ps4g 做特殊处理，要兼容dc,dw数据
            }
            columns.contains("IMSI") -> {
                val imsi: String = row.getField(columns.indexOf("IMSI")) as String
                getNetFromImsi(imsi)
            }
            else -> {
                ""
            }
        }
        val lac = if (columns.contains("LAI")) row.getField(columns.indexOf("LAI")) as String else ""
        val ci = if (columns.contains("CI")) row.getField(columns.indexOf("CI")) as String else ""
        var nid = ""
        if ("" == ci && columns.contains("NEID")) nid = row.getField(columns.indexOf("NEID")) as String
        var sid = ""
        if ("" == ci && columns.contains("SID")) sid = row.getField(columns.indexOf("SID")) as String
        val cgi = Cgi()
        cgi.net = net
        cgi.lac = lac
        cgi.ci = ci
        cgi.nid = nid
        cgi.sid = sid
        return cgi
    }

    /**
     * 4G标准
     * 代码	名称	网络名称
     * 01	中国电信	中国电信互联网
     * 02	中国网通	中国网通互联网
     * 03	中国联通	中国联通互联网
     * 04	中国长城宽带	中国长城互联网
     * 05	中国铁通	中国铁通互联网
     * 06	中国移动	中国移动互联网
     * 08	教育部门	中国教育和科研计算机网
     * 09	中科院	中国科技网
     * 11	广电部门	广电网
     * 99	其他	其他网络
     *
     * @return
     */
    fun formate4GNetToDW(_4gNet: String): String {
        return if (ps4gDwMap.containsKey(_4gNet)) {
            ps4gDwMap[_4gNet] ?: ""
        } else _4gNet
    }

    /**
     * 从tuple中获取坐标信息
     *
     * @return
     */
    fun getCoordFromTuple(tbname: String, fieldValueMap: Map<String, String>): Coord {
        if ("ps_4g_tb_lbs" == tbname) {
            return getLBSCoordFromTuple(fieldValueMap)
        }
        val longitude = fieldValueMap["LONGITUDE"]
        val latitude = fieldValueMap["LATITUDE"]
        return if (longitude == null || latitude == null) {
            Coord(0.0, 0.0)
        } else Coord(longitude, latitude)
    }

    /**
     * 从tuple中获取坐标信息
     *
     * @param tableName
     * @param row
     * @param columns
     * @return
     */
    fun getCoordFromTuple(tableName: String, row: Row, columns: List<String>): Coord {
        if ("ps_4g_tb_lbs" == tableName) {
            return getLBSCoordFromTuple(row, columns)
        }
        val longitude: String = if (columns.contains("LONGITUDE")) row.getField(columns.indexOf("LONGITUDE")) as String else "0"
        val latitude: String = if (columns.contains("LATITUDE")) row.getField(columns.indexOf("LATITUDE")) as String else "0"
        return Coord(longitude, latitude)
    }

    private fun getLBSCoordFromTuple(row: Row, columns: List<String>): Coord {
        if (!lbsIsValid(row, columns)) {
            return Coord(0.0, 0.0)
        }
        val lbsLongitude: String = if (columns.contains("LONGITUDE")) row.getField(columns.indexOf("LONGITUDE")) as String else ""
        val lbsLatitude: String = if (columns.contains("LATITUDE")) row.getField(columns.indexOf("LATITUDE")) as String else ""
        //投影坐标类型
        val projectionCoordinate: String = if (columns.contains("projection_coordinate")) row.getField(columns.indexOf("projection_coordinate")) as String else ""
        return toWgs84(projectionCoordinate, NumberUtils.toDouble(lbsLongitude), NumberUtils.toDouble(lbsLatitude))
    }

    /**
     * 由于LBS数据质量查，需要过滤
     *
     * @return
     */
    private fun lbsIsValid(row: Row, columns: List<String>): Boolean {
        val actionType: String = if (columns.contains("action_type")) row.getField(columns.indexOf("action_type")) as String else ""
        if (!StringUtils.equals(actionType, "39")) { //39标识定位数据，非定位数据直接过滤掉
            return false
        }
        val locationType: String = if (columns.contains("location_type")) row.getField(columns.indexOf("location_type")) as String else ""
        if (StringUtils.equals(locationType, "5")) { //LBS中查询的数据偏移量大
            return false
        }
        //投影坐标类型
        val projectionCoordinate: String = if (columns.contains("projection_coordinate")) row.getField(columns.indexOf("projection_coordinate")) as String else ""
        return StringUtils.isNotEmpty(projectionCoordinate)
    }

    private fun getLBSCoordFromTuple(fieldValueMap: Map<String, String>): Coord {
        if (!lbsIsValid(fieldValueMap)) {
            return Coord(0.0, 0.0)
        }
        val lbsLongitude = fieldValueMap["LONGITUDE"] ?: "0.0"
        val lbsLatitude = fieldValueMap["LATITUDE"] ?: "0.0"
        val projectionCoordinate = fieldValueMap["projection_coordinate"] //投影坐标类型
        return toWgs84(projectionCoordinate, lbsLongitude.toDouble(), lbsLatitude.toDouble())
    }

    /**
     * 由于LBS数据质量查，需要过滤
     *
     * @return
     */
    private fun lbsIsValid(fieldValueMap: Map<String, String>): Boolean {
        val actionType = fieldValueMap["action_type"]
        if (!StringUtils.equals(actionType, "39")) { //39标识定位数据，非定位数据直接过滤掉
            return false
        }
        val locationType = fieldValueMap["location_type"]
        if (StringUtils.equals(locationType, "5")) { //LBS中查询的数据偏移量大
            return false
        }
        val projectionCoordinate = fieldValueMap["projection_coordinate"] //投影坐标类型
        return !StringUtils.isEmpty(projectionCoordinate)
    }

    /**
     * 运营商统一翻译成M\U\T方式表示
     *
     * @param net
     * @return
     */
    fun netTranslate(net: String): String {
        return if (numberLetterMap.containsKey(net)) {
            numberLetterMap[net] ?: ""
        } else net
    }

    fun getNetFromImsi(imsi: String): String {
        var net = "M"
        if (StringUtils.isNotEmpty(imsi)) {
            net = if (imsi.startsWith("46003") || imsi.startsWith("46011")) {
                "T"
            } else if (imsi.startsWith("46001")) {
                "U"
            } else { //46000 46002 46007
                "M"
            }
        }
        return net
    }

    /**
     * 获取基站小区的组合唯一位置地址
     *
     * @param net 网络类型 M 移动 U 联通 T 电信
     * @param net
     * @param lac
     * @param ci
     * @param nid
     * @param sid
     * @return 组合唯一位置地址
     */
    fun assembleLocationStr(net: String, lac: String, ci: String, nid: String, sid: String): String {
        return net + "_" + lac + "_" + ci + "_" + nid + "_" + sid
    }

    /**
     * LBS坐标统一转换
     *
     * @param projection 投影坐标类型
     * @param lon
     * @param lat
     * @return
     */
    fun toWgs84(projection: String?, lon: Double, lat: Double): Coord {
        return when {
            StringUtils.equals(projection, "wgs84") -> {
                Coord(lon, lat)
            }
            StringUtils.equals(projection, "gcj02") -> {
                CoordTranslateUtil.gcj02ToWgs84(lon, lat)
            }
            StringUtils.equals(projection, "bd09") -> {
                CoordTranslateUtil.bd09ToWgs84(lon, lat)
            }
            else -> Coord(lon, lat)
        }
    }

    fun getEventlocation(tableName: String, tableData: Row, columns: List<String>): EventLocation {
        val eventLocation = EventLocation()
        val fieldValuesMap = mutableMapOf<String, String>()
        for (i in columns.indices) {
            fieldValuesMap[columns[i]] = tableData.getField(i) as String
        }
        val cgi: Cgi = getCgiFromTuple(fieldValuesMap)
        //经纬度
        val coord: Coord = getCoordFromTuple(tableName, tableData, columns)
        eventLocation.coord = coord
        eventLocation.cgi = cgi
        return eventLocation
    }

    fun getCgiStrFromEventLocation(eventLocation: EventLocation): String {
        val net: String = eventLocation.cgi?.net ?: ""
        val lac: String = eventLocation.cgi?.lac ?: ""
        val ci: String = eventLocation.cgi?.ci ?: ""
        var nid = ""
        if ("" == ci) nid = eventLocation.cgi?.nid ?: ""
        var sid = ""
        if ("" == ci) sid = eventLocation.cgi?.sid ?: ""
        return assembleLocationStr(net, lac, ci, nid, sid)
    }

    fun isEmptyCoord(coord: Coord?): Boolean {
        return if (coord == null || coord.longitude < 0.1 || coord.latitude < 0.1) true else false
    }

    init {
        ps4gDwMap["01"] = "3"
        ps4gDwMap["02"] = "4"
        ps4gDwMap["03"] = "2"
        ps4gDwMap["04"] = "5"
        ps4gDwMap["05"] = "6"
        ps4gDwMap["06"] = "1"
        ps4gDwMap["08"] = "7"
        ps4gDwMap["11"] = "9"
        ps4gDwMap["99"] = "10"
        numberLetterMap["1"] = "M"
        numberLetterMap["2"] = "U"
        numberLetterMap["3"] = "T"
        numberLetterMap["4"] = "WT"
        numberLetterMap["5"] = "CH"
        numberLetterMap["6"] = "TT"
        numberLetterMap["7"] = "JY"
        numberLetterMap["8"] = "ZK"
        numberLetterMap["9"] = "GD"
        numberLetterMap["10"] = "OT"
    }
}
