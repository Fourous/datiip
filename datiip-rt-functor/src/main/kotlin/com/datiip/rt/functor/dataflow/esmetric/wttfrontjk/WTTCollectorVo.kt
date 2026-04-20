package com.datiip.rt.functor.dataflow.esmetric.wttfrontjk

import org.apache.flink.types.Row

/**
 * @ClassName WTTCollectorVo
 * @Description
 * @Author huyukang
 * @Date 2021/8/2  16:57
 **/
class WTTCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableDataString: String = ""
    var metricType: String = ""
    var neName: String = ""
    var metricId: String = ""
    var metricValue: Double = 0.0
    var beginTime: String = ""
    var recallDescribe: String = ""
    var wttCondition: WTTCondition? = null
    var timeNo: String = ""

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableDataString: String, metricType: String, neName: String, metricId: String, metricValue: Double, beginTime: String, recallDescribe: String, wttCondition: WTTCondition?, timeNo: String) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableDataString = tableDataString
        this.metricType = metricType
        this.neName = neName
        this.metricId = metricId
        this.metricValue = metricValue
        this.beginTime = beginTime
        this.recallDescribe = recallDescribe
        this.wttCondition = wttCondition
        this.timeNo = timeNo
    }


}
