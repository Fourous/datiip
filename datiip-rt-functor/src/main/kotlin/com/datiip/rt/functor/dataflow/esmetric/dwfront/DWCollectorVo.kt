package com.datiip.rt.functor.dataflow.esmetric.dwfront

/**
 * @ClassName DWCollectorVo
 * @Description
 * @Author huyukang
 * @Date 2021/8/17  11:33
 **/
class DWCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableDataString: String = ""
    var metricId: String = ""
    var metricValue: String = ""
    var beginTime: String = ""
    var recallDescribe: String = ""
    var dwCondition: DWCondition? = null
    var timeNo: String = ""

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableDataString: String, metricId: String, metricValue: String, beginTime: String, recallDescribe: String, dwCondition: DWCondition?, timeNo: String) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableDataString = tableDataString
        this.metricId = metricId
        this.metricValue = metricValue
        this.beginTime = beginTime
        this.recallDescribe = recallDescribe
        this.dwCondition = dwCondition
        this.timeNo = timeNo
    }


}
