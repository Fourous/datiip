package com.datiip.rt.functor.dataflow.targetAppear

import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.flink.types.Row

/**
 * created by YuKang Hu on 2020/8/4
 */
class TargetAppearCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var captureTime: Long = -1L
    var cgi: Cgi? = null
    var coord: Coord? = null
    var latesarea: String? = null
    var condition: TargetAppearCondition? = null

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, captureTime: Long, cgi: Cgi?, coord: Coord?, latesarea: String?, condition: TargetAppearCondition?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.captureTime = captureTime
        this.cgi = cgi
        this.coord = coord
        this.latesarea = latesarea
        this.condition = condition
    }


}
