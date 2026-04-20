package com.datiip.rt.functor.dataflow.ntqy

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.ddlk.CityCode
import com.datiip.rt.functor.dataflow.ddlk.DistrictManager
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
import java.util.ArrayList
import java.util.HashMap
import java.util.concurrent.ConcurrentHashMap


/**
 * created by YuKang Hu on 2020/8/7
 */
class NTQYAggregateFunction : KeyedProcessFunction<Tuple, NTQYCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(NTQYAggregateFunction::class.java)

    @Transient
    private lateinit var state: ValueState<NTQYAreaStatusAndTime>

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<NTQYAreaStatusAndTime> = ValueStateDescriptor("inoutState", NTQYAreaStatusAndTime::class.java)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVO: NTQYCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.condition ?: return
            val ntqyAreaStatusAndTime = state.value()
            state.update(NTQYAreaStatusAndTime(collectVO.areas, collectVO.captureTime, collectVO.status, collectVO.activity))
            if (collectVO.captureTime < ntqyAreaStatusAndTime.updateTime) {
                return
            }
            var areaID: String = ""
            val comeInMap: MutableMap<String, ConcurrentHashMap<String, TargetInAreaStatus>> = ConcurrentHashMap()
            val comeOutMap: MutableMap<String, ConcurrentHashMap<String, String>> = ConcurrentHashMap()
            val stayMap: MutableMap<String, ConcurrentHashMap<String, TargetInAreaStatus>> = ConcurrentHashMap()
            for (areaId in collectVO.areas) {
                areaID = areaId
                if (!ntqyAreaStatusAndTime.areas.contains(areaId)) {
                    collectVO.status = 1
                } else {
                    collectVO.status = 0
                }
            }
            for (areaId in ntqyAreaStatusAndTime.areas) {
                areaID = areaId
                if (!collectVO.areas.contains(areaId)) {
                    collectVO.status = 2
                }
            }
            val statisItems: MutableMap<String, NTQYStatisItem> = HashMap()
            val toUpdateItems: List<NTQYStatisItem> = getToUpdateItems(collectVO.homearea, collectVO.curarea, statisItems)
            val targetInAreaStatus = TargetInAreaStatus()
            targetInAreaStatus.homearea = collectVO.homearea
            targetInAreaStatus.msisdn = collectVO.msisdn
            targetInAreaStatus.lastTime = collectVO.captureTime
            if (collectVO.status == 2) {
                for (item in toUpdateItems) {
                    item.out++
                    item.total--
                }
                if (comeInMap.containsKey(areaID) && comeInMap[areaID]?.containsKey(collectVO.msisdn)!!) {
                    comeInMap[areaID]?.remove(collectVO.msisdn)
                } else {
                    if (stayMap.containsKey(areaID)) {
                        val stayMsisdnMap = stayMap[areaID]
                        if (stayMsisdnMap?.containsKey(collectVO.msisdn)!!) {
                            stayMsisdnMap.remove(collectVO.msisdn)
                        }
                    }
                    val comeOutMsisdnMap = comeOutMap.computeIfAbsent(areaID) { ConcurrentHashMap() }
                    comeOutMsisdnMap[collectVO.msisdn] = collectVO.msisdn
                }
            } else if (collectVO.status == 1) {
                for (item in toUpdateItems) {
                    item.`in`++
                    item.total++
                }
                val comeInMsisdnMap = comeInMap.computeIfAbsent(areaID) { ConcurrentHashMap() }
                targetInAreaStatus.enterTime = collectVO.captureTime
                comeInMsisdnMap[collectVO.msisdn] = targetInAreaStatus
            } else {
                if (comeInMap.containsKey(areaID) && comeInMap[areaID]?.containsKey(collectVO.msisdn)!!) {
                    comeInMap[areaID]?.put(collectVO.msisdn, targetInAreaStatus)
                } else {
                    val stayMsisdnMap = stayMap.computeIfAbsent(areaID) { ConcurrentHashMap() }
                    stayMsisdnMap[collectVO.msisdn] = targetInAreaStatus
                }
            }
            when (collectVO.activity) {
                1 -> for (item in toUpdateItems) {
                    item.call++
                }
                2 -> for (item in toUpdateItems) {
                    item.answer++
                }
                3 -> for (item in toUpdateItems) {
                    item.sendSMS++
                }
                4 -> for (item in toUpdateItems) {
                    item.receiveSMS++
                }
                5 -> for (item in toUpdateItems) {
                    item.surfInternet++
                }
            }
            out.collect(getSubWarningResult(collectVO, areaID, condition))
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }


    private fun getToUpdateItems(homearea: String, curarea: String, statisItems: MutableMap<String, NTQYStatisItem>): List<NTQYStatisItem> {
        val toUpdateItems: MutableList<NTQYStatisItem> = ArrayList()
        val cityCode: CityCode? = DistrictManager.instance.getCityCode(homearea)
        val allItem = statisItems.computeIfAbsent("all") { NTQYStatisItem("全部", "corearea") }
        val homeAreaItem = statisItems.computeIfAbsent(homearea) { NTQYStatisItem(homearea, "citycode") }
        toUpdateItems.add(allItem)
        toUpdateItems.add(homeAreaItem)
        when {
            cityCode == null -> {
                val unknownItem = statisItems.computeIfAbsent("unknown") { NTQYStatisItem("未知", "unknown") }
                toUpdateItems.add(unknownItem)
            }
            cityCode.postsort.equals("0001") -> {
                val provinceItem = cityCode.province?.let { statisItems.computeIfAbsent(it) { NTQYStatisItem(cityCode.province, "province") } }
                provinceItem?.let { toUpdateItems.add(it) }
                val domesticItem = statisItems.computeIfAbsent("domestic") { NTQYStatisItem("国内", "domestic") }
                toUpdateItems.add(domesticItem)
            }
            else -> {
                val overseaItem = statisItems.computeIfAbsent("oversea") { NTQYStatisItem("国外", "oversea") }
                toUpdateItems.add(overseaItem)
            }
        }

        if (StringUtils.equals(homearea, curarea)) {
            val localItem = statisItems.computeIfAbsent("local") { NTQYStatisItem("本地", "local") }
            toUpdateItems.add(localItem)
        } else {
            val nonlocalItem = statisItems.computeIfAbsent("nonlocal") { NTQYStatisItem("外地", "nonlocal") }
            toUpdateItems.add(nonlocalItem)
        }
        return toUpdateItems
    }

    private fun getSubWarningResult(collectVO: NTQYCollectorVo, areaId: String, ntqyCondition: NTQYCondition): Row {
        val msisdn: String = collectVO.msisdn
        val tableData: Row = collectVO.tableData
        val areaID: String = areaId
        val captureTime: Long = collectVO.captureTime
        val status = collectVO.status

        val resultData = Row(8)
        resultData.setField(0, collectVO.areas.joinToString(","))
        resultData.setField(1, captureTime)
        resultData.setField(2, msisdn)
        resultData.setField(3, status)
        resultData.setField(4, areaID)
        resultData.setField(5, collectVO.homearea)
        resultData.setField(6, collectVO.curarea)
        resultData.setField(7, collectVO.activity)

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
        if (timestamp >= state.value().updateTime + 12 * 60 * 60 * 1000) {
            state.clear()
        }
    }
}
