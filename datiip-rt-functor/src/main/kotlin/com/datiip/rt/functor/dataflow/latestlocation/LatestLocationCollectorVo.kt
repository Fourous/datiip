package com.datiip.rt.functor.dataflow.latestlocation

import org.apache.flink.types.Row

/**
 * created by YuKang Hu on 2020/8/12
 */
class LatestLocationCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var userNum: String = ""
    var imsi: String = ""
    var cgi: String? = null
    var captureTime: Long = -1L
    var lon = 0.0
    var lat = 0.0
    var geoHash: String? = null
    var lbsCapturetime = 0L
    var lbsLon = 0.0
    var lbsLat = 0.0
    var lbsGeoHash: String? = null
    var curArea: String? = null
    var homeArea: String? = null
    var arriveProvinceTime: Long = 0L

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, userNum: String, imsi: String, cgi: String?, captureTime: Long, lon: Double, lat: Double, geoHash: String?, lbsCapturetime: Long, lbsLon: Double, lbsLat: Double, lbsGeoHash: String?, curArea: String?, homeArea: String?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.userNum = userNum
        this.imsi = imsi
        this.cgi = cgi
        this.captureTime = captureTime
        this.lon = lon
        this.lat = lat
        this.geoHash = geoHash
        this.lbsCapturetime = lbsCapturetime
        this.lbsLon = lbsLon
        this.lbsLat = lbsLat
        this.lbsGeoHash = lbsGeoHash
        this.curArea = curArea
        this.homeArea = homeArea
        this.arriveProvinceTime = if (0L == captureTime) lbsCapturetime else captureTime
    }


}
