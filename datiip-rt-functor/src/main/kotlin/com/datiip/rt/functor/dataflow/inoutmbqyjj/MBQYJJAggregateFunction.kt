package com.datiip.rt.functor.dataflow.inoutmbqyjj

import com.datiip.rt.common.row.RowUtil
import org.apache.commons.lang3.StringUtils
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory

/**
 * created by YuKang Hu on 2020/7/28
 */
class MBQYJJAggregateFunction : KeyedProcessFunction<Tuple, MBQYJJAreaCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(MBQYJJAggregateFunction::class.java)

    @Transient
    private lateinit var state: ValueState<MBQYJJTimeAndType>
    private val cacheM: MutableMap<String,MBQYJJAreaCollectorVo> = mutableMapOf()

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<MBQYJJTimeAndType> = ValueStateDescriptor("mbqyjjState", MBQYJJTimeAndType::class.java)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVO: MBQYJJAreaCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.condition ?: return
            if(!condition.nums.contains(collectVO.userNum)){
                return
            }
            if(cacheM.containsKey(collectVO.userNum)){
                cacheM[collectVO.userNum]!!.captureTime = collectVO.captureTime
            }
            logger.info("processElement get cacheM:$cacheM")
            var mbqyjjState = state.value()
            if (mbqyjjState == null){
                val timestamp = System.currentTimeMillis()
                ctx.timerService().registerProcessingTimeTimer(timestamp + condition.timer)
                mbqyjjState = MBQYJJTimeAndType()
                state.update(mbqyjjState)
            }
            mbqyjjState.condition = condition
            val tuples = mbqyjjState.tuples
            val tar = collectVO.userNum
            if(StringUtils.equals(collectVO.status, Status.IN.toString())){
                tuples[tar] = collectVO
            }

        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }

    private fun getSubWarningResult(collectVO: MBQYJJAreaCollectorVo): Row {
        val tableData: Row = collectVO.tableData
        val resultData = Row(7)
        resultData.setField(0, collectVO.userNum)
        resultData.setField(1, collectVO.captureTime)
        resultData.setField(2, collectVO.areaId)
        resultData.setField(3, collectVO.cgi)
        resultData.setField(4, collectVO.longitude)
        resultData.setField(5, collectVO.latitude)
        resultData.setField(6, collectVO.status)

        val result = Row(6)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, RowUtil.toTableData(tableData))
        result.setField(4, "mbqyjjInOut")
        result.setField(5, resultData)
        return result
    }

    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        val mbqyjjTimeAndType = state.value()
        val tuples = mbqyjjTimeAndType.tuples
        logger.info("onTimer get cacheM:$cacheM")
        if(tuples.size >= mbqyjjTimeAndType.condition!!.gatherNum){
            val keys = tuples.keys
            val cacheKeys = cacheM.keys
            val isSetEqual = isSetEqual(keys,cacheKeys)
            val iterator = tuples.entries.iterator()
            if(!isSetEqual){
                cacheM.clear()
                logger.info("onTimer clear cacheM:$cacheM")
                while (iterator.hasNext()){
                    val entry = iterator.next()
                    cacheM[entry.key] = entry.value
                    out.collect(getSubWarningResult(entry.value))
                }
                logger.info("onTimer put cacheM:$cacheM")
            }

        }
        state.clear()
        logger.info("onTimer get clear state:${state.value()}")
        //ctx.timerService().registerProcessingTimeTimer(timestamp + mbqyjjTimeAndType.condition!!.timer)
    }

    private fun isSetEqual(keys: MutableSet<String>, cacheKeys: MutableSet<String>): Boolean {
        if(keys.isNullOrEmpty()&&cacheKeys.isNullOrEmpty()){
            return true
        }
        if(keys.isNullOrEmpty()||cacheKeys.isNullOrEmpty()||keys.size == 0|| cacheKeys.size == 0 || keys.size != cacheKeys.size){
            return false
        }
        val keysIterator = keys.iterator()
        var isEqual = true
        while (keysIterator.hasNext()){
            if(!cacheKeys.contains(keysIterator.next())){
                isEqual = false
            }
        }
        return isEqual
    }

}
