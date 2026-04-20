package com.datiip.rt.functor.dataflow.esmetric.delayrate

/**
 * @ClassName DelayRateCollectorVo
 * @Description
 * @Author huyukang
 * @Date 2021/11/15  16:28
 **/

class DelayRateCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableDataString: String = ""
    var beginTime: String = ""
    var busiBeginTime: String = ""
    var metricId = ""
    var dataSource = ""
    var recallDescribe: String = ""
    var timeDimention: String = ""
    var delayRateCondition: DelayRateCondition? = null

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableDataString: String, beginTime: String, busiBeginTime: String, metricId: String, dataSource: String, recallDescribe: String, timeDimention: String, delayRateCondition: DelayRateCondition?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableDataString = tableDataString
        this.beginTime = beginTime
        this.busiBeginTime = busiBeginTime
        this.metricId = metricId
        this.dataSource = dataSource
        this.recallDescribe = recallDescribe
        this.timeDimention = timeDimention
        this.delayRateCondition = delayRateCondition
    }


}
