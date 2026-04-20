package com.datiip.rt.functor.dataflow.inoutmbqyjj

import org.apache.flink.types.Row

/**
 * created by YuKang Hu on 2020/7/28
 */
class MBQYJJAreaCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var areaId: String = ""
    var status: String = ""
    var userNum: String = ""
    var captureTime: Long = -1L
    var longitude: Double = 0.0
    var latitude: Double = 0.0
    var cgi: String? = null
    var condition: MBQYJJCondition? = null

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, areaId: String, status: String, userNum: String, captureTime: Long, longitude: Double, latitude: Double, cgi: String?, condition: MBQYJJCondition?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.areaId = areaId
        this.status = status
        this.userNum = userNum
        this.captureTime = captureTime
        this.longitude = longitude
        this.latitude = latitude
        this.cgi = cgi
        this.condition = condition
    }

}
