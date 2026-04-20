package com.datiip.rt.functor.dataflow.inoutMBQY

import com.datiip.rt.functor.dataflow.inout.AreaStatus
import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.flink.types.Row


/**
 * created by YuKang Hu on 2020/7/24
 */
class MBQYInOutAreaCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var captureTime: Long = -1L
    var curArea: String = ""
    var statusType: AreaStatus.StatusType? = null
    var areaStatus: AreaStatus? = null
    var coord: Coord = Coord()
    var fieldValueMap: MutableMap<String, String> = mutableMapOf()
    var hasBeenInArea: Boolean = false
    var condition: MBQYCondition? = null

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, captureTime: Long, curArea: String, statusType: AreaStatus.StatusType?, areaStatus: AreaStatus?, coord: Coord, fieldValueMap: MutableMap<String, String>, hasBeenInArea: Boolean, condition: MBQYCondition?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.captureTime = captureTime
        this.curArea = curArea
        this.statusType = statusType
        this.areaStatus = areaStatus
        this.coord = coord
        this.fieldValueMap = fieldValueMap
        this.hasBeenInArea = hasBeenInArea
        this.condition = condition
    }


}
