package com.datiip.rt.functor.dataflow.zdrpftl

import com.datiip.rt.common.row.RowUtil
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.common.state.ListState
import org.apache.flink.api.common.state.ListStateDescriptor
import org.apache.flink.api.common.state.MapState
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.state.StateTtlConfig
import org.apache.flink.api.common.time.Time
import org.apache.flink.api.common.typeinfo.TypeHint
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.api.java.typeutils.ListTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory


/**
 * created by YuKang Hu on 2020/8/11
 */
class PFTLAggregateFunction : KeyedProcessFunction<Tuple, PFTLCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(PFTLAggregateFunction::class.java)

    @Transient
    private lateinit var missionListStateM: MapState<String, ListState<PFTLTimeAndSid>>

    override fun open(parameters: Configuration) {
        val descriptor: MapStateDescriptor<String, ListState<PFTLTimeAndSid>> = MapStateDescriptor("zdrpftlStateM", TypeInformation.of(String::class.java), ListTypeInfo.of(object : TypeHint<ListState<PFTLTimeAndSid>>() {}))
        missionListStateM = runtimeContext.getMapState(descriptor)
    }

    override fun processElement(collectVO: PFTLCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.condition ?: return
            val missionID = collectVO.missionID
            var listState = missionListStateM.get(missionID)
            if (listState == null) {
                val stateDescriptor = ListStateDescriptor<PFTLTimeAndSid>("zdrpftlListState", PFTLTimeAndSid::class.java)
                val ttlConfig = StateTtlConfig.newBuilder(Time.of(condition.windowSize, condition.timeUnit))
                    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                    .useProcessingTime()
                    .build()
                stateDescriptor.enableTimeToLive(ttlConfig)
                listState = runtimeContext.getListState(stateDescriptor)
                missionListStateM.put(missionID, listState)
            }

            val iterator = listState.get().iterator()
            while (iterator.hasNext()) {
                val pftlTimeAndSid = iterator.next()
                val oldSid = pftlTimeAndSid.sid
                if (oldSid == collectVO.sid) {
                    return
                }
            }
            listState.add(PFTLTimeAndSid(collectVO.sid))
            val count = listState.get().count()
            logger.info("listState size:$count")
            if (count >= condition.cnt) {
                out.collect(getSubWarningResult(collectVO, count))
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }


    private fun getSubWarningResult(collectVO: PFTLCollectorVo, size: Int): Row {

        val resultData = Row(4)
        resultData.setField(0, collectVO.mark)
        resultData.setField(1, collectVO.captureTime)
        resultData.setField(2, size)
        resultData.setField(3, collectVO.sid)

        val result = Row(6)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, RowUtil.toTableData(collectVO.tableData))
        result.setField(4, "zdrpftl")
        result.setField(5, resultData)
        return result
    }

}
