package com.datiip.rt.functor.dataflow.zdrpftl

import org.apache.flink.types.Row

/**
 * created by YuKang Hu on 2020/8/11
 */
class PFTLCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var mark: String = ""
    var captureTime: Long = -1L
    var sid: String = ""
    var condition: PFTLCondition? = null

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, mark: String, captureTime: Long, sid: String, condition: PFTLCondition?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.mark = mark
        this.captureTime = captureTime
        this.sid = sid
        this.condition = condition
    }

}
