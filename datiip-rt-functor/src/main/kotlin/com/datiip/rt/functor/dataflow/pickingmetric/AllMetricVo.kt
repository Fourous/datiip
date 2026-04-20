package com.datiip.rt.functor.dataflow.pickingmetric

/**
 * @ClassName AllMetricVo
 * @Description
 * @Author huyukang
 * @Date 2021/10/27  16:59
 **/
class AllMetricVo {
    var tableName: String = ""
    var modelID: String = ""
    var missionID: String = ""
    var tableDataString: String = ""
    var recallDescribe: String = ""
    var jobName: String = ""
    var jobType: String = ""
    var letName: String = ""
    var letType: String = ""
    var metric: String = ""
    //var metricId: String = ""
    var metricValue: Long = 0L
    //var metricType: String = ""
    var type: String = ""
    var table: String = ""
    var dataSource: String = ""
    var sourceName: String = ""
    var ptBeginTime: String = ""
    var ptEndTime: String = ""
    var etBeginTime: String = ""
    var etEndTime: String = ""
    var areaCode: String = ""
    var dbId: String = ""
    var batch: String = ""
    var network: String = ""
    var spcode: String = ""
    var max: Long = 0L
    var min: Long = 0L
    var count: Long = 0L
    var mean: Double = 0.toDouble()
    var rate: Double = 0.toDouble()
    var rowBeginTime: String = ""
    var ptdInterval: Long = 0L
    var nodeId: String = ""
    var errorInfo: String = ""

    constructor()
    constructor(tableName: String, modelID: String, missionID: String, tableDataString: String, recallDescribe: String, jobName: String, jobType: String, letName: String, letType: String, metric: String, metricValue: Long, type: String, table: String, dataSource: String, sourceName: String, ptBeginTime: String, ptEndTime: String, etBeginTime: String, etEndTime: String, areaCode: String, dbId: String, batch: String, network: String, spcode: String, max: Long, min: Long, count: Long, mean: Double, rate: Double, rowBeginTime: String, ptdInterval: Long, nodeId: String, errorInfo: String) {
        this.tableName = tableName
        this.modelID = modelID
        this.missionID = missionID
        this.tableDataString = tableDataString
        this.recallDescribe = recallDescribe
        this.jobName = jobName
        this.jobType = jobType
        this.letName = letName
        this.letType = letType
        this.metric = metric
        this.metricValue = metricValue
        this.type = type
        this.table = table
        this.dataSource = dataSource
        this.sourceName = sourceName
        this.ptBeginTime = ptBeginTime
        this.ptEndTime = ptEndTime
        this.etBeginTime = etBeginTime
        this.etEndTime = etEndTime
        this.areaCode = areaCode
        this.dbId = dbId
        this.batch = batch
        this.network = network
        this.spcode = spcode
        this.max = max
        this.min = min
        this.count = count
        this.mean = mean
        this.rate = rate
        this.rowBeginTime = rowBeginTime
        this.ptdInterval = ptdInterval
        this.nodeId = nodeId
        this.errorInfo = errorInfo
    }

    override fun toString(): String {
        return "AllMetricVo(tableName='$tableName', modelID='$modelID', missionID='$missionID', tableDataString='$tableDataString', recallDescribe='$recallDescribe', jobName='$jobName', jobType='$jobType', letName='$letName', letType='$letType', metric='$metric', metricValue=$metricValue, type='$type', table='$table', dataSource='$dataSource', sourceName='$sourceName', ptBeginTime='$ptBeginTime', ptEndTime='$ptEndTime', etBeginTime='$etBeginTime', etEndTime='$etEndTime', areaCode='$areaCode', dbId='$dbId', batch='$batch', network='$network', spcode='$spcode', max=$max, min=$min, count=$count, mean=$mean, rate=$rate, rowBeginTime='$rowBeginTime', ptdInterval=$ptdInterval, nodeId='$nodeId', errorInfo='$errorInfo')"
    }


}
