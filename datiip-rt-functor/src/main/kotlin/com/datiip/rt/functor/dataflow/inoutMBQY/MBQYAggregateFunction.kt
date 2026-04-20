package com.datiip.rt.functor.dataflow.inoutMBQY

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.ddlk.CityVo
import com.datiip.rt.functor.dataflow.ddlk.DistrictManager
import com.datiip.rt.functor.dataflow.ddlk.DistrictVo
import com.datiip.rt.functor.dataflow.inout.AreaStatus
import com.datiip.rt.functor.dataflow.inout.AreaStatus.StatusType
import com.datiip.rt.functor.dataflow.inout.Coord
import com.datiip.rt.functor.dataflow.inout.LocationUtils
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
import kotlin.math.abs


/**
 * created by YuKang Hu on 2020/7/24
 */
class MBQYAggregateFunction : KeyedProcessFunction<Tuple, MBQYInOutAreaCollectorVo, Row>() {
    private val logger = LoggerFactory.getLogger(MBQYAggregateFunction::class.java)

    @Transient
    private lateinit var state: ValueState<MBQYAreaStatusTypeAndTime>

    override fun open(parameters: Configuration) {
        val descriptor: ValueStateDescriptor<MBQYAreaStatusTypeAndTime> = ValueStateDescriptor("inoutState", MBQYAreaStatusTypeAndTime::class.java)
        state = runtimeContext.getState(descriptor)
    }

    override fun processElement(collectVO: MBQYInOutAreaCollectorVo, ctx: Context, out: Collector<Row>) {
        try {
            val condition = collectVO.condition ?: return
            val mbqyAreaStatusTypeAndTime = state.value()
            state.update(MBQYAreaStatusTypeAndTime(collectVO.captureTime, collectVO.hasBeenInArea, collectVO.statusType!!, collectVO.captureTime))
            if (!checkAppearCities(condition.appearCities, collectVO.curArea)) {
                return
            }
            if (collectVO.statusType != AreaStatus.StatusType.OUT) {
                mbqyAreaStatusTypeAndTime.hasBeenInArea = true
                logger.info("now in area! we should get a result with status=${collectVO.statusType?.status}")
            } else {
                mbqyAreaStatusTypeAndTime.hasBeenInArea = false
            }
            var isLast = 0
            if (mbqyAreaStatusTypeAndTime.updateTime < collectVO.captureTime && collectVO.coord.longitude > 0 && collectVO.coord.latitude > 0) {
                isLast = 1
                mbqyAreaStatusTypeAndTime.updateTime = collectVO.captureTime
            }
            var stay = 0L
            if (mbqyAreaStatusTypeAndTime.statusType == collectVO.statusType) {
                stay = abs(collectVO.captureTime - mbqyAreaStatusTypeAndTime.entertime)
            } else {
                mbqyAreaStatusTypeAndTime.entertime = collectVO.captureTime
            }
            if (!checkInOutType(condition.inOutType, mbqyAreaStatusTypeAndTime.statusType, collectVO.statusType!!, mbqyAreaStatusTypeAndTime.hasBeenInArea)) {
                return
            }
            val cityCode = collectVO.curArea
            val districtVo: DistrictVo? = DistrictManager.instance.getDistrictVo(cityCode, collectVO.coord.longitude, collectVO.coord.latitude)
            var districtId: String? = ""
            if (districtVo != null) {
                districtId = districtVo.id
            }
            val des = getDes(collectVO.tableName, collectVO.fieldValueMap)
            if (collectVO.coord.longitude <= 0 && collectVO.coord.latitude <= 0) {
                val city: CityVo? = DistrictManager.instance.getCityVo(cityCode)
                try {
                    if (city != null) {
                        collectVO.coord.longitude = city.centerX!!.toDouble()
                        collectVO.coord.latitude = city.centerY!!.toDouble()
                    }
                } catch (e: NullPointerException) {
                    logger.error("this city has no Centerinfo")
                }
            }
            val accountInfo: String? = collectVO.fieldValueMap["accountInfo"] ?: ""
            val groupID = if (accountInfo == null) "" else getGroupIdFromInfo(accountInfo)
            val net: String? = getNetFromTuple(collectVO.fieldValueMap, collectVO.tableName)
            val province: String = DistrictManager.instance.getProvinceByCityCode(cityCode)
            out.collect(getSubWarningResult(collectVO, isLast, stay, districtId, des, groupID, net, province, condition))
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }

    private fun getNetFromTuple(fieldValueMap: Map<String, String>, tbName: String): String? {
        var net = fieldValueMap["net"] ?: ""
        when {
            StringUtils.startsWith(tbName, "dc_tb_dx") -> {
                net = "3"
            }
            StringUtils.startsWith(tbName, "dc_tb_lt") -> {
                net = "2"
            }
            StringUtils.startsWith(tbName, "dc_tb_yd") -> {
                net = "1"
            }
        }
        return net
    }


    private fun getGroupIdFromInfo(account_ifo: String): String? {
        val info = account_ifo.split(",").toTypedArray()
        val groupInfo = info[0]
        if (StringUtils.isNotEmpty(groupInfo) || StringUtils.isNotBlank(groupInfo)) {
            val value = groupInfo.split("=").toTypedArray()
            return value[1]
        }
        return ""
    }

    private fun getDes(tableName: String, fieldValueMap: MutableMap<String, String>): String {
        return when (tableName) {
            "ps_4g_tb_lbs" -> getLbsDes(tableName, fieldValueMap)
            "ps_4g_tb_netdate_taxi" -> getNetDateTaxiDes(tableName, fieldValueMap)
            else -> ""
        }
    }

    private fun getNetDateTaxiDes(tableName: String, fieldValueMap: MutableMap<String, String>): String {
        val action = fieldValueMap["action"]

        if (StringUtils.isEmpty(action) ||
            !StringUtils.equals("by", action)) return ""

        val speed = fieldValueMap["speed"]
        val angle = fieldValueMap["angle"]
        val lon = fieldValueMap["lon"]
        val lat = fieldValueMap["lat"]
        if (StringUtils.isEmpty(lon) && StringUtils.isEmpty(lat)) return ""

        val strBuilder = java.lang.StringBuilder()
        strBuilder.append("speed:").append(speed).append(",")
            .append("angle:").append(angle)
        return strBuilder.toString()
    }

    private fun getLbsDes(tableName: String, fieldValueMap: MutableMap<String, String>): String {
        val lbsLongitude = fieldValueMap["lbs_longitude"]
        val lbsLatitude = fieldValueMap["lbs_latitude"]
        val projectionCoordinate = fieldValueMap["projection_coordinate"] //投影坐标类型

        val locationType = fieldValueMap["location_type"]
        val longitude = fieldValueMap["longitude"]
        val latitude = fieldValueMap["latitude"]

        val wgs84coord: Coord = LocationUtils.toWgs84(projectionCoordinate, lbsLongitude!!.toDouble(), lbsLatitude!!.toDouble())

        val strBuilder = StringBuilder()
        strBuilder.append("longitude:").append(longitude).append(",")
            .append("latitude:").append(latitude).append(",")
            .append("lbsLatitude:").append(lbsLatitude).append(",")
            .append("lbsLongitude:").append(lbsLongitude).append(",")
            .append("lbsLon:").append(wgs84coord.longitude).append(",")
            .append("lbsLat:").append(wgs84coord.latitude).append(",")
            .append("projectionCoordinate:").append(projectionCoordinate).append(",")
            .append("locationType:").append(locationType)

        return strBuilder.toString()
    }

    private fun getSubWarningResult(collectVO: MBQYInOutAreaCollectorVo, isLast: Int, stay: Long, districtId: String?, des: String, groupID: String?, net: String?, province: String, mbqyCondition: MBQYCondition): Row {
        val tableData: Row = collectVO.tableData
        val captureTime: Long = collectVO.captureTime

        val resultData = Row(9)
        resultData.setField(0, mbqyCondition.inOutType)
        resultData.setField(1, captureTime)
        resultData.setField(2, isLast)
        resultData.setField(3, stay)
        resultData.setField(4, districtId)
        resultData.setField(5, des)
        resultData.setField(6, groupID)
        resultData.setField(7, net)
        resultData.setField(8, province)

        val result = Row(6)
        result.setField(0, collectVO.tableName)
        result.setField(1, collectVO.modelID)
        result.setField(2, collectVO.missionID)
        result.setField(3, RowUtil.toTableData(tableData))
        result.setField(4, collectVO.tableName)
        result.setField(5, resultData)
        return result
    }

    private fun checkAppearCities(appearCities: List<String>?, curArea: String): Boolean {
        return appearCities == null || appearCities.isEmpty() || appearCities.contains(curArea)
    }


    private fun checkInOutType(inOutType: String, lastStatus: StatusType,
                               currentStatus: StatusType, hasBeenInArea: Boolean): Boolean {
        return when {
            StringUtils.isBlank(inOutType) -> {
                true
            }
            StringUtils.equals(inOutType, "1") -> {
                !(lastStatus === StatusType.OUT && currentStatus === StatusType.OUT)
            }
            else -> {
                currentStatus === StatusType.OUT && hasBeenInArea
            }
        }
    }
}
