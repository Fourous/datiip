package com.datiip.rt.functor.dataflow.rlmd

import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.flink.types.Row
import java.util.HashSet

/**
 * created by ZhiHui Liu on 2020/8/11
 */
class RLMDCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var areaId: String = ""
    var condition: RLMDCondition? = null
    var subAreaId: String = ""
    var subAreaType: Int = 0
    var inOutType: Int = 0
    var inOut: Int = 0
    var accumulator: RLMDAggregateAccumulator? = null
    var captureTime: Long = 0L
    var cgiSubAreas: Set<RLMDSubArea> = HashSet()
    var coordSubAreas: Set<RLMDSubArea> = HashSet()
    var cgi: Cgi = Cgi()
    var coord: Coord = Coord()

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, areaId: String, condition: RLMDCondition?, subAreaId: String, subAreaType: Int, inOutType: Int, inOut: Int, accumulator: RLMDAggregateAccumulator?, captureTime: Long, cgiSubAreas: Set<RLMDSubArea>, coordSubAreas: Set<RLMDSubArea>, cgi: Cgi, coord: Coord) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.areaId = areaId
        this.condition = condition
        this.subAreaId = subAreaId
        this.subAreaType = subAreaType
        this.inOutType = inOutType
        this.inOut = inOut
        this.accumulator = accumulator
        this.captureTime = captureTime
        this.cgiSubAreas = cgiSubAreas
        this.coordSubAreas = coordSubAreas
        this.cgi = cgi
        this.coord = coord
    }


}
