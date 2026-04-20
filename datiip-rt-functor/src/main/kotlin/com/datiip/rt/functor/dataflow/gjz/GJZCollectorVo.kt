package com.datiip.rt.functor.dataflow.gjz

import com.datiip.rt.functor.dataflow.inout.Cgi
import org.apache.flink.types.Row

/**
 * created by YuKang Hu on 2020/7/29
 */
class GJZCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var tableDataStr: String = ""
    var warningTime: Long = 0L
    var cgi: Cgi? = null
    var message: String = ""
    var condition: GJZCondition? = null

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, tableDataStr: String, warningTime: Long, cgi: Cgi?, message: String, condition: GJZCondition?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.tableDataStr = tableDataStr
        this.warningTime = warningTime
        this.cgi = cgi
        this.message = message
        this.condition = condition
    }

}
