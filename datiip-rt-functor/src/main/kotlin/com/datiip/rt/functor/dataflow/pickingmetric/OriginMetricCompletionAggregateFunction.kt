package com.datiip.rt.functor.dataflow.pickingmetric

import com.alibaba.fastjson.JSONObject
import org.apache.flink.api.common.state.MapState
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.api.common.typeinfo.TypeHint
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.api.java.typeutils.MapTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.*

class OriginMetricCompletionAggregateFunction : KeyedProcessFunction<Tuple, AllMetricVo, Row>() {

    private val logger = LoggerFactory.getLogger(OriginMetricCompletionAggregateFunction::class.java)

    /*@Transient
    private lateinit var statsMap: MapState<String, MutableMap<String, Any>>*/

    private var statsMap = mutableMapOf<String, MutableMap<String, Any>>()
    //private lateinit var lastRow: ValueState<AllMetricVo>
    @Transient
    private lateinit var lastState: ValueState<Long>


    /*@Transient
    private lateinit var lastCount: ValueState<Long>*/

    @Transient
    private lateinit var timeAndStatsMap: MapState<Long,MutableMap<String, MutableMap<String, Any>>>

    override fun open(parameters: Configuration) {
        //val descriptor = MapStateDescriptor("metricValueAggregate", TypeInformation.of(String::class.java), MapTypeInfo.of(object : TypeHint<MutableMap<String, Any>>() {}))
        val timeStateDescriptor = MapStateDescriptor("timeAndStateMetricValueAggregate", TypeInformation.of(Long::class.java), MapTypeInfo.of(object : TypeHint<MutableMap<String, MutableMap<String, Any>>>() {}))
        val lastStateDescriptor: ValueStateDescriptor<Long> = ValueStateDescriptor("lastTimestamp", Long::class.java)
        //val lastRowDescriptor: ValueStateDescriptor<AllMetricVo> = ValueStateDescriptor("lastRow", AllMetricVo::class.java)
        //statsMap = runtimeContext.getMapState(descriptor)
        //val lastCountDescriptor: ValueStateDescriptor<Long> = ValueStateDescriptor("lastCount", Long::class.java)
        lastState = runtimeContext.getState(lastStateDescriptor)
        timeAndStatsMap = runtimeContext.getMapState(timeStateDescriptor)
        //lastCount = runtimeContext.getState(lastCountDescriptor)

        //lastRow = runtimeContext.getState(lastRowDescriptor)
    }

    override fun processElement(allMetricVo: AllMetricVo, ctx: Context, out: Collector<Row>) {
        /*val currentKey = ctx.currentKey
        val tableName = currentKey.getField<String>(0)
        val modelID = currentKey.getField<String>(1)
        val missionID = currentKey.getField<String>(2)
        val recallDescribe = currentKey.getField<String>(3)*/

        val statsKey = "${allMetricVo.jobName};${allMetricVo.letName};${allMetricVo.metric};${allMetricVo.type};${allMetricVo.table};${allMetricVo.ptBeginTime};${allMetricVo.etBeginTime}"

        //val statsKey = getKeyString(currentKey)
        logger.info("statsKey=================${statsKey}")
        logger.info("statsMap.keys()=================${statsMap.keys}")
        logger.info("statsMap.contains(statsKey)=================${statsMap.contains(statsKey)}")
        logger.info("System.currentTimeMillis()=================${System.currentTimeMillis()}")
        val timeStamp = TimeStr2Format.getTimeStamp(allMetricVo.ptEndTime)
        val afterOneHourTime = TimeStr2Format.getAfterOneHourTime()
        val lastStateTime = lastState.value() ?: Long.MAX_VALUE
        /*val lastCal = lastCount.value() ?: Long.MAX_VALUE
        if(lastCal == Long.MAX_VALUE){
            lastCount.update(timeStamp)
        }*/

        if (lastStateTime == Long.MAX_VALUE) {
            lastState.update(afterOneHourTime)
            ctx.timerService().registerProcessingTimeTimer(afterOneHourTime)
        }

        logger.info("lastStateTime=================${lastStateTime}==TimeStr2Format.getAfterOneHourTime()==${afterOneHourTime}==Long.MAX_VALUE======${Long.MAX_VALUE}")


        if (lastStateTime != Long.MAX_VALUE && afterOneHourTime != lastStateTime){
            lastState.update(afterOneHourTime)
            timeAndStatsMap.put(afterOneHourTime, mutableMapOf())
            statsMap = mutableMapOf()
        }

        logger.info("type=================${allMetricVo.type}")
        logger.info("timeStamp == afterOneHourTime=====$timeStamp ===== $afterOneHourTime============${timeStamp == afterOneHourTime}")
        if(timeStamp == afterOneHourTime){
            when (allMetricVo.type) {
                "gauge" -> {
                    if (!allMetricVo.metric.startsWith("datiip.etl", true)) {
                        return
                    }
                    if (statsMap.contains(statsKey)) {
                        statsMap[statsKey]!![METRIC_VALUE] = allMetricVo.metricValue
                    } else {
                        statsMap[statsKey] = mutableMapOf(
                            NODE_ID to allMetricVo.nodeId,
                            METRIC_NAME to allMetricVo.metric,
                            METRIC_ID to if (allMetricVo.metric in listOf("datiip.etl.local_overstock", "datiip.etl.kafka_offset")) allMetricVo.metric else "datiip.etl.custom_gauge",
                            METRIC_VALUE to allMetricVo.metricValue,
                            METRIC_TYPE to if (allMetricVo.metric in listOf("datiip.etl.local_overstock", "datiip.etl.kafka_offset")) "data_quality" else "data_processing",
                            BEGIN_TIME to allMetricVo.ptBeginTime,
                            END_TIME to allMetricVo.ptEndTime,
                            BUSI_BEGIN_TIME to allMetricVo.etBeginTime,
                            BUSI_END_TIME to allMetricVo.etEndTime,
                            TABLE_NAME to allMetricVo.table,
                            DATA_SOURCE to allMetricVo.dataSource,
                            SOURCE_NAME to allMetricVo.sourceName,
                            JOB_NAME to allMetricVo.jobName,
                            LET_NAME to allMetricVo.letName,
                            BATCH to allMetricVo.batch,
                            MEASURE_TIME_MIN to allMetricVo.min,
                            MEASURE_TIME_MAX to allMetricVo.max,
                            MEASURE_TIME_MEAN to allMetricVo.mean,
                            RATE to allMetricVo.rate,
                            AREA_CODE to allMetricVo.areaCode,
                            JOB_TYPE to allMetricVo.jobType,
                            LET_TYPE to allMetricVo.letType,
                            DB_ID to allMetricVo.dbId,
                            NETWORK to allMetricVo.network,
                            SPCODE to allMetricVo.spcode,
                            ERROR_INFO to allMetricVo.errorInfo
                        )
                    }
                }
                "timer", "histogram" -> {
                    if (!allMetricVo.metric.startsWith("datiip.etl", true)) {
                        return
                    }
                    if (statsMap.contains(statsKey)) {
                        val minOld = statsMap[statsKey]!![MEASURE_TIME_MIN].toString().toLong()
                        val maxOld = statsMap[statsKey]!![MEASURE_TIME_MAX].toString().toLong()
                        val countOld = statsMap[statsKey]!![METRIC_VALUE].toString().toLong()
                        val meanOld = statsMap[statsKey]!![MEASURE_TIME_MEAN].toString().toDouble()

                        statsMap[statsKey]!![METRIC_VALUE] = countOld + allMetricVo.count
                        if (allMetricVo.max > maxOld) {
                            statsMap[statsKey]!![MEASURE_TIME_MAX] = allMetricVo.max
                        }
                        if (allMetricVo.min < minOld) {
                            statsMap[statsKey]!![MEASURE_TIME_MIN] = allMetricVo.min
                        }
                        statsMap[statsKey]!![MEASURE_TIME_MEAN] = ((meanOld * countOld) + (allMetricVo.mean * allMetricVo.count)) / (countOld + allMetricVo.count)
                    } else {
                        statsMap[statsKey] = mutableMapOf(
                            NODE_ID to allMetricVo.nodeId,
                            BEGIN_TIME to allMetricVo.ptBeginTime,
                            END_TIME to allMetricVo.ptEndTime,
                            BUSI_BEGIN_TIME to allMetricVo.etBeginTime,
                            BUSI_END_TIME to allMetricVo.etEndTime,
                            TABLE_NAME to allMetricVo.table,
                            DATA_SOURCE to allMetricVo.dataSource,
                            SOURCE_NAME to allMetricVo.sourceName,
                            JOB_NAME to allMetricVo.jobName,
                            LET_NAME to allMetricVo.letName,
                            BATCH to allMetricVo.batch,
                            MEASURE_TIME_MIN to allMetricVo.min,
                            MEASURE_TIME_MAX to allMetricVo.max,
                            MEASURE_TIME_MEAN to allMetricVo.mean,
                            RATE to allMetricVo.rate,
                            AREA_CODE to allMetricVo.areaCode,
                            JOB_TYPE to allMetricVo.jobType,
                            LET_TYPE to allMetricVo.letType,
                            DB_ID to allMetricVo.dbId,
                            NETWORK to allMetricVo.network,
                            SPCODE to allMetricVo.spcode,
                            METRIC_NAME to allMetricVo.metric,
                            METRIC_ID to "datiip.etl.custom_${allMetricVo.type}",
                            METRIC_VALUE to allMetricVo.count,
                            METRIC_TYPE to "data_processing",
                            ERROR_INFO to allMetricVo.errorInfo
                        )
                    }
                }
                "meter" -> {
                    if (!allMetricVo.metric.startsWith("datiip.etl", true)) {
                        return
                    }
                    if (statsMap.contains(statsKey)) {
                        val countOld = statsMap[statsKey]!![METRIC_VALUE].toString().toLong()
                        val rateOld = statsMap[statsKey]!![RATE].toString().toDouble()
                        statsMap[statsKey]!![METRIC_VALUE] = countOld + allMetricVo.count
                        val secondsFromStartHour = TimeStr2Format.secondsFromStartHour(allMetricVo.rowBeginTime)
                        if (secondsFromStartHour >= 0) {
                            statsMap[statsKey]!![RATE] = ((rateOld * secondsFromStartHour) + (allMetricVo.rate * allMetricVo.ptdInterval)) / (secondsFromStartHour + allMetricVo.ptdInterval)
                        }
                    } else {
                        statsMap[statsKey] = mutableMapOf(
                            NODE_ID to allMetricVo.nodeId,
                            BEGIN_TIME to allMetricVo.ptBeginTime,
                            END_TIME to allMetricVo.ptEndTime,
                            BUSI_BEGIN_TIME to allMetricVo.etBeginTime,
                            BUSI_END_TIME to allMetricVo.etEndTime,
                            TABLE_NAME to allMetricVo.table,
                            DATA_SOURCE to allMetricVo.dataSource,
                            SOURCE_NAME to allMetricVo.sourceName,
                            JOB_NAME to allMetricVo.jobName,
                            LET_NAME to allMetricVo.letName,
                            BATCH to allMetricVo.batch,
                            MEASURE_TIME_MIN to allMetricVo.min,
                            MEASURE_TIME_MAX to allMetricVo.max,
                            MEASURE_TIME_MEAN to allMetricVo.mean,
                            RATE to allMetricVo.rate,
                            AREA_CODE to allMetricVo.areaCode,
                            JOB_TYPE to allMetricVo.jobType,
                            LET_TYPE to allMetricVo.letType,
                            DB_ID to allMetricVo.dbId,
                            NETWORK to allMetricVo.network,
                            SPCODE to allMetricVo.spcode,
                            METRIC_NAME to allMetricVo.metric,
                            METRIC_ID to "datiip.etl.custom_meter",
                            METRIC_VALUE to allMetricVo.count,
                            METRIC_TYPE to "data_processing",
                            ERROR_INFO to allMetricVo.errorInfo
                        )
                    }
                }
                "counter" -> {
                    if (!allMetricVo.metric.startsWith("datiip.etl", true) && (allMetricVo.metric != "rows-valid")) {
                        return
                    }
                    if (statsMap.contains(statsKey)) {
                        val countOld = statsMap[statsKey]!![METRIC_VALUE].toString().toLong()
                        statsMap[statsKey]!![METRIC_VALUE] = countOld + allMetricVo.metricValue
                    } else {
                        statsMap[statsKey] = mutableMapOf(
                            METRIC_NAME to allMetricVo.metric,
                            METRIC_ID to if (allMetricVo.metric == "rows-valid") "datiip.etl.flow_incr" else "datiip.etl.custom_counter",
                            METRIC_TYPE to if (allMetricVo.metric == "rows-valid") "data_quality" else "data_processing",
                            METRIC_VALUE to allMetricVo.metricValue,
                            NODE_ID to allMetricVo.nodeId,
                            BEGIN_TIME to allMetricVo.ptBeginTime,
                            END_TIME to allMetricVo.ptEndTime,
                            BUSI_BEGIN_TIME to allMetricVo.etBeginTime,
                            BUSI_END_TIME to allMetricVo.etEndTime,
                            TABLE_NAME to allMetricVo.table,
                            DATA_SOURCE to allMetricVo.dataSource,
                            SOURCE_NAME to allMetricVo.sourceName,
                            JOB_NAME to allMetricVo.jobName,
                            LET_NAME to allMetricVo.letName,
                            BATCH to allMetricVo.batch,
                            MEASURE_TIME_MIN to allMetricVo.min,
                            MEASURE_TIME_MAX to allMetricVo.max,
                            MEASURE_TIME_MEAN to allMetricVo.mean,
                            RATE to allMetricVo.rate,
                            AREA_CODE to allMetricVo.areaCode,
                            JOB_TYPE to allMetricVo.jobType,
                            LET_TYPE to allMetricVo.letType,
                            DB_ID to allMetricVo.dbId,
                            NETWORK to allMetricVo.network,
                            SPCODE to allMetricVo.spcode,
                            ERROR_INFO to allMetricVo.errorInfo
                        )
                    }
                }
            }
            timeAndStatsMap.put(afterOneHourTime,statsMap)
        }

    }

    /*private fun getKeyString(currentKey: Tuple): String {
        //val missionID = currentKey.getField<String>(0)
        val jobName = currentKey.getField<String>(4)
        val letName = currentKey.getField<String>(5)
        val metric = currentKey.getField<String>(6)
        val type = currentKey.getField<String>(7)
        val table = currentKey.getField<String>(8)
        val ptBeginTime = currentKey.getField<String>(9)
        val etBeginTime = currentKey.getField<String>(10)

        return "$jobName;$letName;$metric;$type;$table;$ptBeginTime;$etBeginTime"
    }*/


    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        //statsMap.clear()
        val afterOneHourTime = TimeStr2Format.getAfterOneHourTime()
        //val lastTime = lastState.value()
        logger.info("onTimer System.currentTimeMillis()=================${System.currentTimeMillis()}")
        logger.info("onTimer timestamp=================${timestamp}")
        logger.info("onTimer afterOneHourTime=================${afterOneHourTime}")
        //logger.info("onTimer lastTime=================${lastTime}")
        //lastState.update(afterOneHourTime)
        ctx.timerService().registerProcessingTimeTimer(afterOneHourTime)
        val currentKey = ctx.currentKey
        val tableName = currentKey.getField<String>(0)
        val modelID = currentKey.getField<String>(1)
        val missionID = currentKey.getField<String>(2)
        val recallDescribe = currentKey.getField<String>(3)
        if(afterOneHourTime != timestamp){
            val getStatsMap = timeAndStatsMap.get(timestamp)
            timeAndStatsMap.remove(timestamp)
            logger.info("onTimer getStatsMap.isNullOrEmpty()=================${getStatsMap.isNullOrEmpty()}")
            if(getStatsMap.isNullOrEmpty()){
                return
            }
            val iterator = getStatsMap.iterator()

            while (iterator.hasNext()) {
                val stat = iterator.next().value
                val jsonM = hashMapOf<String, Any>()
                val tagM = hashMapOf<String, String>()

                logger.info("onTimer stat END_TIME==================:${stat[END_TIME].toString()}")

                val nodeId = stat[NODE_ID]?.toString() ?: error("can not found node id")
                val jobName = stat[JOB_NAME]?.toString() ?: error("can not found job name")
                val tableName1 = stat[TABLE_NAME]?.toString() ?: error("can not found table name")
                val letName = stat[LET_NAME]?.toString() ?: error("can not found let name")
                val jobType = stat[JOB_TYPE]?.toString() ?: error("can not found job type")
                val letType = stat[LET_TYPE]?.toString() ?: error("can not found let type")
                val metricValue = stat[METRIC_VALUE]?.toString() ?: error("can not found metric_value")
                val ptBeginTime = stat[BEGIN_TIME]?.toString() ?: error("can not found begin_time")
                val ptEndTime = stat[END_TIME]?.toString() ?: error("can not found end_time")
                val etBeginTime = stat[BUSI_BEGIN_TIME]?.toString() ?: error("can not found busi_begin_time")
                val etEndTime = stat[BUSI_END_TIME]?.toString() ?: error("can not found busi_end_time")
                val metricId = stat[METRIC_ID]?.toString() ?: error("can not found metric_id")
                val metricName = stat[METRIC_NAME]?.toString() ?: error("can not found metric_name")
                val statBatch = stat[BATCH]?.toString() ?: error("can not found batch")
                val metricType = stat[METRIC_TYPE]?.toString() ?: error("can not found metric_type")
                val dbId = stat[DB_ID]?.toString() ?: ""
                val statNetwork = stat[NETWORK]?.toString() ?: ""
                val statSpcode = stat[SPCODE]?.toString() ?: ""
                val dataSource = stat[DATA_SOURCE]?.toString() ?: error("can not found data_source")
                val sourceName = stat[SOURCE_NAME]?.toString() ?: error("can not found source_name")
                val areaCode = stat[AREA_CODE]?.toString() ?: ""
                val errorInfo = stat[ERROR_INFO]?.toString() ?: ""
                tagM["metric_name"] = metricName
                tagM["metric_type"] = metricType
                tagM["data_source"] = dataSource
                tagM["source_name"] = sourceName
                tagM["table_name"] = tableName1
                tagM["job_name"] = jobName
                tagM["job_type"] = jobType
                tagM["let_name"] = letName
                tagM["let_type"] = letType
                tagM["db_id"] = dbId
                tagM["network"] = statNetwork
                tagM["spcode"] = statSpcode
                tagM["batch"] = statBatch
                tagM["busi_begin_time"] = etBeginTime
                tagM["busi_end_time"] = etEndTime
                tagM["error_info"] = errorInfo
                tagM["uuid"] = UUID.randomUUID().toString()
                jsonM["node_id"] = nodeId
                jsonM["area_code"] = areaCode
                jsonM["metric_id"] = metricId
                jsonM["metric_value"] = metricValue
                jsonM["begin_time"] = ptBeginTime
                jsonM["end_time"] = ptEndTime
                jsonM["tags"] = tagM
                val jsonString = JSONObject(jsonM).toJSONString()
                val row = Row(1)
                row.setField(0, jsonString)
                val result = Row(7)
                result.setField(0, tableName)
                result.setField(1, modelID)
                result.setField(2, missionID)
                result.setField(3, "")
                result.setField(4, "pickMetricJsonCompletion")
                result.setField(5, row)
                result.setField(6, recallDescribe)
                logger.info("result==================:$result")
                iterator.remove()
                out.collect(result)
            }
        }
    }
}
