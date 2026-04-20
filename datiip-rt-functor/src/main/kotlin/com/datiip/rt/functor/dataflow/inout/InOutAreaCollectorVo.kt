/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

import org.apache.flink.types.Row

/**
 * created by Xiao Zeng on 2020/6/5
 */
class InOutAreaCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var captureTime: Long = -1L

    var cgi: Cgi? = null
    var coord: Coord? = null
    var condition: JCZDQYCondition? = null

    constructor() {}

    constructor (
        tableName: String,
        modelID: String,
        missionID: String,
        tableData: Row,
        captureTime: Long = -1L,
        cgi: Cgi? = null,
        coord: Coord? = null,
        condition: JCZDQYCondition
    ) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.captureTime = captureTime
        this.cgi = cgi
        this.coord = coord
        this.condition = condition
    }
}
