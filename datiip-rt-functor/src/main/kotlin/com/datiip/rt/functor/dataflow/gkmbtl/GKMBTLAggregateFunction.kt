package com.datiip.rt.functor.dataflow.gkmbtl

import org.apache.commons.collections.CollectionUtils
import org.apache.commons.lang3.StringUtils
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory


/**
 * created by YuKang Hu on 2020/8/6
 */
class GKMBTLAggregateFunction : KeyedProcessFunction<Tuple, GKMBTLCollectorVo, Row>() {

    private val logger = LoggerFactory.getLogger(GKMBTLAggregateFunction::class.java)

    override fun processElement(collectVO: GKMBTLCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.condition ?: return
            logger.info(collectVO.userNum)
            logger.info(collectVO.receiverNum)
            if (collectVO.userNum.isEmpty() || collectVO.receiverNum.isEmpty()) {
                return
            }
            val iterator = condition.contactGroupM.entries.iterator()
            val keys = mutableSetOf<String>()
            while (iterator.hasNext()) {
                val entry = iterator.next()
                val key = entry.key
                keys.add(key)
            }
            val contactSet: Set<String> = condition.contactTypes
            val areas = condition.areas
            val userGroupId = condition.contactGroupM[collectVO.userNum]
            val relateGroupId = condition.contactGroupM[collectVO.receiverNum]

            //布控的预警类型为空(所有)或11
            if (keys.contains(collectVO.userNum) && (CollectionUtils.isEmpty(contactSet) || contactSet.contains(AlarmType.CoreAreaTargetContact.alarmType))) {
                var areaId = ""
                for (area in areas) {
                    if (area.isInCoreArea(collectVO.cgi!!)) {
                        areaId = area.areaID
                    }
                }
                if (areaId.isNotBlank()) {
                    out.collect(getSubWarningResult(collectVO, areaId, AlarmType.CoreAreaTargetContact.desc, userGroupId!!))
                    return
                }
            }
            //管控人群内通联(14):本端号码与对端号码同属一个人群
            if (contactSet.contains(AlarmType.GroupTargetContact.alarmType)
                && checkSameGroupForTarget(userGroupId!!, relateGroupId!!)
                && keys.contains(collectVO.userNum)
                && keys.contains(collectVO.receiverNum)) {
                var areaId = ""
                for (area in areas) {
                    areaId = when {
                        area.isInCoreArea(collectVO.cgi!!) -> {
                            area.areaID
                        }
                        area.isInBufferArea(collectVO.cgi!!) -> {
                            area.areaID
                        }
                        else -> {
                            ""
                        }
                    }
                }
                out.collect(getSubWarningResult(collectVO, areaId, AlarmType.GroupTargetContact.desc, userGroupId))
                return
            }
            //本端和对端属于特定人群(16)
            if (contactSet.contains(AlarmType.ContactBetweenGroups.alarmType)
                && checkContactGroup(userGroupId!!, relateGroupId!!)
                && keys.contains(collectVO.userNum)
                && keys.contains(collectVO.receiverNum)) {
                var areaId = ""
                for (area in areas) {
                    areaId = when {
                        area.isInCoreArea(collectVO.cgi!!) -> {
                            area.areaID
                        }
                        area.isInBufferArea(collectVO.cgi!!) -> {
                            area.areaID
                        }
                        else -> {
                            ""
                        }
                    }
                }
                out.collect(getSubWarningResult(collectVO, areaId, AlarmType.ContactBetweenGroups.desc, relateGroupId))
                return
            }
            //管控目标通联(12)
            if (keys.contains(collectVO.userNum) && keys.contains(collectVO.receiverNum) && contactSet.contains(AlarmType.TargetContact.alarmType)) {
                var areaId = ""
                for (area in areas) {
                    areaId = when {
                        area.isInCoreArea(collectVO.cgi!!) -> {
                            area.areaID
                        }
                        area.isInBufferArea(collectVO.cgi!!) -> {
                            area.areaID
                        }
                        else -> {
                            ""
                        }
                    }
                }
                out.collect(getSubWarningResult(collectVO, areaId, AlarmType.TargetContact.desc, userGroupId!!))
                return
            }
            //任意人与管控目标相互通信,对端属于管控目标(13)
            if (contactSet.contains(AlarmType.CoreAreaContactTarget.alarmType) && keys.contains(collectVO.receiverNum)) {
                var areaId = ""
                for (area in areas) {
                    areaId = when {
                        area.isInCoreArea(collectVO.cgi!!) -> {
                            area.areaID
                        }
                        area.isInBufferArea(collectVO.cgi!!) -> {
                            area.areaID
                        }
                        else -> {
                            ""
                        }
                    }
                }
                if (areaId.isNotEmpty()) {
                    out.collect(getSubWarningResult(collectVO, areaId, AlarmType.CoreAreaContactTarget.desc, relateGroupId!!))
                }
            }

        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }


    /**
     * 判断两个目标是否同属一个人群
     *
     * @param userGroupId
     * @param relateGroupId
     * @return
     */
    private fun checkSameGroupForTarget(userGroupId: String, relateGroupId: String): Boolean {
        return (StringUtils.isNotEmpty(userGroupId) && StringUtils.isNotEmpty(relateGroupId)
            && StringUtils.equals(userGroupId, relateGroupId))
    }

    /**
     * 特定人群与特定人群通联
     *
     * @param userGroupId
     * @param relateGroupId
     * @return
     */
    private fun checkContactGroup(userGroupId: String, relateGroupId: String): Boolean {
        return StringUtils.isNotEmpty(userGroupId) && StringUtils.isNotEmpty(relateGroupId)
            && !StringUtils.equals(userGroupId, relateGroupId)
    }

    private fun getSubWarningResult(collectVO: GKMBTLCollectorVo, areaId: String, alarmType: String, groupid: String): Row {
        val captureTime: Long = collectVO.captureTime
        val resultData = Row(5)
        resultData.setField(0, collectVO.receiverNum)
        resultData.setField(1, captureTime)
        resultData.setField(2, areaId)
        resultData.setField(3, alarmType)
        resultData.setField(4, groupid)

        val result = Row(6)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, collectVO.tableDataString)
        result.setField(4, "gkmbtl")
        result.setField(5, resultData)
        return result
    }

}
