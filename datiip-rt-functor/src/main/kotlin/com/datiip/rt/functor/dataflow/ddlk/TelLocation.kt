package com.datiip.rt.functor.dataflow.ddlk

import java.io.Serializable

class TelLocation : Serializable {
    var msisdn: String? = null
    var imsi: String? = null
    var cgi: String? = null
    var capturetime = 0L
    var lon = 0.0
    var lat = 0.0
    var geoHash: String? = null
    var lbsCapturetime = 0L
    var lbsLon = 0.0
    var lbsLat = 0.0
    var lbsGeoHash: String? = null
    var curArea: String? = null
    var homeArea: String? = null
    var arriveProvinceTime = 0L

    constructor() {}
    constructor(msisdn: String?, imsi: String?, cgi: String?, capturetime: Long,
                lon: Double, lat: Double, geoHash: String?, lbsCapturetime: Long, lbsLon: Double,
                lbsLat: Double, lbsGeoHash: String?, curArea: String?, homeArea: String?) {
        this.msisdn = msisdn
        this.imsi = imsi
        this.cgi = cgi
        this.capturetime = capturetime
        this.lon = lon
        this.lat = lat
        this.geoHash = geoHash
        this.lbsCapturetime = lbsCapturetime
        this.lbsLon = lbsLon
        this.lbsLat = lbsLat
        this.lbsGeoHash = lbsGeoHash
        this.curArea = curArea
        this.homeArea = homeArea
        arriveProvinceTime = if (0L == capturetime) lbsCapturetime else capturetime
    }

}
