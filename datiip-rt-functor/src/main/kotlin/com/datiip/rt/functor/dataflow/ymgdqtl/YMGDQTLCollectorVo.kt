package com.datiip.rt.functor.dataflow.ymgdqtl

import com.datiip.rt.functor.dataflow.inout.Cgi
import org.apache.flink.types.Row

/**
 * created by YuKang Hu on 2020/8/4
 */
class YMGDQTLCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var tableDataString: String = ""
    var captureTime: Long = -1L
    var cgi: Cgi? = null
    var userNum: String = ""
    var homeArea: String = ""
    var relateHomeAC: String = ""
    var sid: String = ""
    var condition: YMGDQTLCondition? = null

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, tableDataString: String, captureTime: Long, cgi: Cgi?, userNum: String, homeArea: String, relateHomeAC: String, sid: String, condition: YMGDQTLCondition?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.tableDataString = tableDataString
        this.captureTime = captureTime
        this.cgi = cgi
        this.userNum = userNum
        this.homeArea = homeArea
        this.relateHomeAC = relateHomeAC
        this.sid = sid
        this.condition = condition
    }

}
