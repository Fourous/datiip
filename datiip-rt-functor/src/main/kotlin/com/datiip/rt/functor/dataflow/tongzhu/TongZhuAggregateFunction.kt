package com.datiip.rt.functor.dataflow.tongzhu

import com.datiip.rt.common.row.RowUtil
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

/**
 * created by YuKang Hu on 2020/8/13
 */
class TongZhuAggregateFunction : KeyedProcessFunction<Tuple, TongZhuCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(TongZhuAggregateFunction::class.java)

    @Transient
    private lateinit var state: ValueState<TongZhuStateTime>

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<TongZhuStateTime> = ValueStateDescriptor("tongzhuStateTime", TongZhuStateTime::class.java)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVO: TongZhuCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.condition ?: return
            //val tongZhuStateTime = state.3value()
            state.update(TongZhuStateTime(collectVO.rzsj))
            val dateTimeFormatter = DateTimeFormatter.ofPattern("yyyyMMdd")
            val rz_date = LocalDateTime.parse(collectVO.rzsj.toString(), dateTimeFormatter)
            val relate_rz_date = LocalDateTime.parse(collectVO.relate_rzsj.toString(), dateTimeFormatter)
            if (collectVO.lgbm == collectVO.relate_lgbm && collectVO.zjhm != collectVO.relate_zjhm && (rz_date == relate_rz_date && collectVO.rzfh == collectVO.relate_rzfh || collectVO.rzsj - collectVO.relate_rzsj <= 300 || collectVO.rzsj - collectVO.relate_rzsj >= -300)) {
                out.collect(getSubWarningResult(collectVO, condition))
            } else {
                return
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }


    private fun getSubWarningResult(collectVO: TongZhuCollectorVo, tongZhuCondition: TongZhuCondition): Row {
        val zjhm: String = collectVO.zjhm
        val relate_zjhm: String = collectVO.relate_zjhm
        val tableData: Row = collectVO.tableData
        val rzsj: Long = collectVO.rzsj

        val resultData = Row(8)
        resultData.setField(0, collectVO.lgbm)
        resultData.setField(1, rzsj)
        resultData.setField(2, zjhm)
        resultData.setField(3, collectVO.rzfh)
        resultData.setField(4, collectVO.relate_lgbm)
        resultData.setField(5, collectVO.relate_rzsj)
        resultData.setField(6, relate_zjhm)
        resultData.setField(7, collectVO.relate_rzfh)

        val result = Row(6)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, RowUtil.toTableData(tableData))
        result.setField(4, collectVO.tableName)
        result.setField(5, resultData)
        return result
    }

    override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
        if (timestamp >= state.value().stateTime + 12 * 60 * 60 * 1000) {
            state.clear()
        }
    }
}

