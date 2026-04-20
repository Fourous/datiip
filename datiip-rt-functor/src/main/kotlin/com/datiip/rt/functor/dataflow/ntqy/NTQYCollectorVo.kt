package com.datiip.rt.functor.dataflow.ntqy

import org.apache.flink.types.Row

/**
 * created by YuKang Hu on 2020/8/7
 */
class NTQYCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var msisdn: String = ""
    var curarea: String = ""
    var homearea: String = ""
    var areas: Set<String> = emptySet()
    var captureTime: Long = -1L

    /**
     * 1  //进入区域（之前在区域外，现在在区域内）
     * 2 //离开区域（现在在区域外，之前在区域内）
     * 0 //留在区域（现在和之前都在区域内）
     */
    var status: Int = 0

    /**
     * 0  Null,
     * 1,//打电话
     * 2,//接电话
     * 3, //发短信
     * 4, //收短信
     * 5 //上网
     */
    var activity: Int = 0
    var condition: NTQYCondition? = null

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, msisdn: String, curarea: String, homearea: String, areas: Set<String>, captureTime: Long, status: Int, activity: Int, condition: NTQYCondition?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.msisdn = msisdn
        this.curarea = curarea
        this.homearea = homearea
        this.areas = areas
        this.captureTime = captureTime
        this.status = status
        this.activity = activity
        this.condition = condition
    }


}
