package com.datiip.rt.functor.dataflow.pickingmetric

/**
 * @ClassName OutMetric
 * @Description
 * @Author huyukang
 * @Date 2021/10/27  10:20
 **/
data class OutMetric(
    val metricName: String,
    val metricValue: Long,
    val min: Long,
    val max: Long,
    val mean: Double,
    val rate: Double,
    val count: Long,
    val ptBeginTime: String,
    val ptEndTime: String,
    val dataSource: String,
    val sourceName: String,
    val tableName: String,
    val jobName: String,
    val letName: String,
    val batch: String,
    val etBeginTime: String,
    val etEndTime: String,
    val errorInfo: String
) {
    override fun toString(): String {
        return "OutMetric(metricName='$metricName', metricValue=$metricValue, min=$min, max=$max, mean=$mean, rate=$rate, count=$count, ptBeginTime='$ptBeginTime', ptEndTime='$ptEndTime', dataSource='$dataSource', sourceName='$sourceName', tableName='$tableName', jobName='$jobName', letName='$letName', batch='$batch', etBeginTime='$etBeginTime', etEndTime='$etEndTime', errorInfo='$errorInfo')"
    }
}
