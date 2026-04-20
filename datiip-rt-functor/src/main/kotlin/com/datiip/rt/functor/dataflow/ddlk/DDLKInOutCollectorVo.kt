package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.flink.types.Row

/**
 * created by YuKang Hu on 2020/7/21
 */
class DDLKInOutCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var curArea: String = ""
    var areaCode: String? = null
    var atDestination: Boolean = false
    var coord: Coord? = null
    var cgi: Cgi? = null
    var captureTime: Long = -1L
    var condition: MBDDLKCondition? = null
    var userNum: String = ""

    constructor() {}
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, curArea: String, areaCode: String?, atDestination: Boolean, coord: Coord?, cgi: Cgi?, captureTime: Long, condition: MBDDLKCondition?, userNum: String) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.curArea = curArea
        this.areaCode = areaCode
        this.atDestination = atDestination
        this.coord = coord
        this.cgi = cgi
        this.captureTime = captureTime
        this.condition = condition
        this.userNum = userNum
    }


}
