package com.datiip.rt.functor.dataflow.rlfxww

import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.flink.types.Row
import java.util.concurrent.ConcurrentHashMap

/**
 * created by YuKang Hu on 2020/7/30
 */
class RLFXWWCollectorVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableData: Row = Row(0)
    var flowType = 0
    var areaType = 0
    var direction = 0
    var captureTime: Long = 0L
    var coreAreas: MutableSet<String> = HashSet()
    var extendedAreas: Set<String>? = HashSet()
    var directionFlowMap: RLFXWWAggregateResult? = null
    var areaMap: Map<String, RLFXWWArea> = ConcurrentHashMap()
    var coord: Coord = Coord()
    var condition: RLFXWWCondition? = null

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableData: Row, flowType: Int, areaType: Int, direction: Int, captureTime: Long, coreAreas: MutableSet<String>, extendedAreas: Set<String>, directionFlowMap: RLFXWWAggregateResult?, areaMap: Map<String, RLFXWWArea>, coord: Coord, condition: RLFXWWCondition?) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableData = tableData
        this.flowType = flowType
        this.areaType = areaType
        this.direction = direction
        this.captureTime = captureTime
        this.coreAreas = coreAreas
        this.extendedAreas = extendedAreas
        this.directionFlowMap = directionFlowMap
        this.areaMap = areaMap
        this.coord = coord
        this.condition = condition
    }


}
