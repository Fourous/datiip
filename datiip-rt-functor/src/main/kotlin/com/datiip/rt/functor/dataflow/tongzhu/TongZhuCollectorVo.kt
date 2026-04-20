package com.datiip.rt.functor.dataflow.tongzhu

import org.apache.flink.types.Row

/**
 * created by YuKang Hu on 2020/8/10
 */
class TongZhuCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var lgbm: String = ""
    var relate_lgbm: String = ""
    var zjhm: String = ""
    var relate_zjhm: String = ""
    var rzsj: Long = -1L
    var relate_rzsj: Long = 0L
    var rzfh: String = ""
    var relate_rzfh: String = ""
    var condition: TongZhuCondition? = null

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, lgbm: String, relate_lgbm: String, zjhm: String, relate_zjhm: String, rzsj: Long, relate_rzsj: Long, rzfh: String, relate_rzfh: String, condition: TongZhuCondition?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.lgbm = lgbm
        this.relate_lgbm = relate_lgbm
        this.zjhm = zjhm
        this.relate_zjhm = relate_zjhm
        this.rzsj = rzsj
        this.relate_rzsj = relate_rzsj
        this.rzfh = rzfh
        this.relate_rzfh = relate_rzfh
        this.condition = condition
    }


}
