package com.datiip.rt.functor.dataflow.gkmbtl

import com.datiip.rt.functor.dataflow.inout.Cgi
import org.apache.flink.types.Row

/**
 * created by YuKang Hu on 2020/8/6
 */
class GKMBTLCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var tableDataString: String = ""
    var captureTime: Long = -1L
    var cgi: Cgi? = null
    var userNum: String = ""
    var receiverNum: String = ""
    var condition: GKMBTLCondition? = null

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, tableDataString: String, captureTime: Long, cgi: Cgi?, userNum: String, receiverNum: String, condition: GKMBTLCondition?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.tableDataString = tableDataString
        this.captureTime = captureTime
        this.cgi = cgi
        this.userNum = userNum
        this.receiverNum = receiverNum
        this.condition = condition
    }


}
