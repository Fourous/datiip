package com.datiip.rt.svr.service.impl

import com.datiip.rt.common.vo.mission.DiversionMissionVo
import com.datiip.rt.common.vo.mission.FunctorVo
import com.datiip.rt.common.vo.mission.MissionVo
import com.datiip.rt.common.vo.mission.ModelMissionVo
import com.datiip.rt.common.vo.mission.RunletVo
import com.datiip.rt.common.vo.voice.AudioFingerPrint
import com.datiip.rt.common.vo.voice.InLidKws
import com.datiip.rt.common.vo.voice.Keyword
import com.datiip.rt.common.vo.voice.LidMonitor
import com.datiip.rt.common.vo.voice.MonitorTarget
import com.datiip.rt.common.vo.voice.VoicePrint
import com.datiip.rt.functor.dataflow.voiceComparison.RequestBody
import com.datiip.rt.functor.dataflow.voiceComparison.VoiceComparisonWindowFunction
import com.datiip.rt.service.impl.MissionServiceImpl
import com.datiip.rt.service.impl.ModelServiceImpl
import com.datiip.rt.svr.constants.VoiceConstants.Companion.monitorInAfpMonitor
import com.datiip.rt.svr.constants.VoiceConstants.Companion.monitorInLidKwsMonitor
import com.datiip.rt.svr.constants.VoiceConstants.Companion.monitorKwsMonitor
import com.datiip.rt.svr.constants.VoiceConstants.Companion.monitorLidMonitor
import com.datiip.rt.svr.constants.VoiceConstants.Companion.monitorTarget
import com.datiip.rt.svr.constants.VoiceConstants.Companion.monitorVPMonitor
import com.datiip.rt.svr.service.VoiceService
import com.datiip.rt.svr.util.UUIDUtil
import com.datiip.rt.vo.response.Error
import com.datiip.rt.vo.response.ErrorCase
import com.datiip.rt.vo.response.ModelState
import com.datiip.rt.vo.response.ModelStatus
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import okhttp3.MediaType
import okhttp3.Response
import okhttp3.ResponseBody
import java.time.LocalDateTime
import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.*

/**
 * created by Xiao Zeng on 2020/12/18
 */
class VoiceServiceImpl : VoiceService {

    /**
     * 模型服务
     */
    private val modelService = ModelServiceImpl()

    /**
     * 模型任务服务
     */
    private val missionService = MissionServiceImpl(modelService)

    /**
     * jackson序列化、反序列化
     */
    private val objectMapper = ObjectMapper().registerKotlinModule().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

    override fun startMonitorVPMonitor(): Any {
        return modelService.start(monitorVPMonitor, false)
    }

    override fun stopMonitorVPMonitor(): Any {
        return modelService.stop(monitorVPMonitor)
    }

    /**
     * 声纹布控 - 声纹比对接口
     */
    override fun monitorVPMonitor(sourceId: String, vps: List<VoicePrint>): Any {
        val status = modelService.status(monitorVPMonitor)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            val dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
            val now = LocalDateTime.now()
            val startTime = now.atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val endTime = now.plusDays(1).atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val properties = mutableMapOf<String, Any>()
            properties["sourceID"] = sourceId
            properties["vps"] = vps
            val runletVo = RunletVo(monitorVPMonitor, listOf(FunctorVo("voicePrintIdentify", "voicePrintIdentify", properties)))
            val modelMissionVo = ModelMissionVo(listOf(runletVo))
            val missionVo = MissionVo(UUIDUtil.getID(), monitorVPMonitor, startTime, endTime, modelMissionVo, DiversionMissionVo(), "", "")
            missionService.submitMission(objectMapper.writeValueAsString(missionVo))
        } else {
            Error(ErrorCase.ERROR.case, "can not submit monitorVPMonitor mission, model is not running.")
        }
    }


    override fun unMonitorVPMonitor(id: String): Any {
        val status = modelService.status(monitorVPMonitor)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            missionService.deleteMission(id)
        } else {
            Error(ErrorCase.ERROR.case, "can not delete monitorVPMonitor mission, model is not running.")
        }
    }

    override fun startMonitorTarget(): Any {
        return modelService.start(monitorTarget, false)
    }

    override fun stopMonitorTarget(): Any {
        return modelService.stop(monitorTarget)
    }

    /**
     * 目标号码语音订阅 - 过滤
     */
    override fun monitorTarget(sourceId: String, targets: List<MonitorTarget>): Any {
        val status = modelService.status(monitorTarget)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            val dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
            val now = LocalDateTime.now()
            val startTime = now.atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val endTime = now.plusDays(1).atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val properties = mutableMapOf<String, Any>()
            properties["sourceID"] = sourceId
            properties["targets"] = targets
            val runletVo = RunletVo(monitorTarget, listOf(FunctorVo("voiceTargetFilter", "voiceTargetFilter", properties)))
            val modelMissionVo = ModelMissionVo(listOf(runletVo))
            val missionVo = MissionVo(UUIDUtil.getID(), monitorTarget, startTime, endTime, modelMissionVo, DiversionMissionVo(), "", "")
            missionService.submitMission(objectMapper.writeValueAsString(missionVo))
        } else {
            Error(ErrorCase.ERROR.case, "can not submit monitorTarget mission, model is not running.")
        }
    }

    override fun unMonitorTarget(id: String): Any {
        val status = modelService.status(monitorTarget)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            missionService.deleteMission(id)
        } else {
            Error(ErrorCase.ERROR.case, "can not delete monitorTarget mission, model is not running.")
        }
    }

    override fun startMonitorLidMonitor(): Any {
        return modelService.start(monitorLidMonitor, false)
    }

    override fun stopMonitorLidMonitor(): Any {
        return modelService.stop(monitorLidMonitor)
    }
    /**
     * 特定语种语音订阅 - 过滤
     */
    override fun monitorLidMonitor(sourceId: String, targets: List<LidMonitor>): Any {
        val status = modelService.status(monitorLidMonitor)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            val dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
            val now = LocalDateTime.now()
            val startTime = now.atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val endTime = now.plusDays(1).atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val properties = mutableMapOf<String, Any>()
            properties["sourceID"] = sourceId
            properties["targets"] = targets
            val runletVo = RunletVo(monitorLidMonitor, listOf(FunctorVo("lidMonitorFilter", "lidMonitorFilter", properties)))
            val modelMissionVo = ModelMissionVo(listOf(runletVo))
            val missionVo = MissionVo(UUIDUtil.getID(), monitorLidMonitor, startTime, endTime, modelMissionVo, DiversionMissionVo(), "", "")
            missionService.submitMission(objectMapper.writeValueAsString(missionVo))
        } else {
            Error(ErrorCase.ERROR.case, "can not submit monitorLidMonitor mission, model is not running.")
        }
    }

    override fun unMonitorLidMonitor(id: String): Any {
        val status = modelService.status(monitorLidMonitor)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            missionService.deleteMission(id)
        } else {
            Error(ErrorCase.ERROR.case, "can not delete monitorLidMonitor mission, model is not running.")
        }
    }

    override fun startMonitorKwsMonitor(): Any {
        return modelService.start(monitorKwsMonitor, false)
    }

    override fun stopMonitorKwsMonitor(): Any {
        return modelService.stop(monitorKwsMonitor)
    }
    /**
     * 语音关键词布控 - 过滤
     */
    override fun monitorKwsMonitor(sourceId: String, kws: List<Keyword>): Any {
        val status = modelService.status(monitorKwsMonitor)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            val dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
            val now = LocalDateTime.now()
            val startTime = now.atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val endTime = now.plusDays(1).atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val properties = mutableMapOf<String, Any>()
            properties["sourceID"] = sourceId
            properties["kws"] = kws
            val runletVo = RunletVo(monitorKwsMonitor, listOf(FunctorVo("kwsMonitorFilter", "kwsMonitorFilter", properties)))
            val modelMissionVo = ModelMissionVo(listOf(runletVo))
            val missionVo = MissionVo(UUIDUtil.getID(), monitorKwsMonitor, startTime, endTime, modelMissionVo, DiversionMissionVo(), "", "")
            missionService.submitMission(objectMapper.writeValueAsString(missionVo))
        } else {
            Error(ErrorCase.ERROR.case, "can not submit monitorKwsMonitor mission, model is not running.")
        }
    }

    override fun unMonitorKwsMonitor(id: String): Any {
        val status = modelService.status(monitorKwsMonitor)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            missionService.deleteMission(id)
        } else {
            Error(ErrorCase.ERROR.case, "can not delete monitorKwsMonitor mission, model is not running.")
        }
    }

    override fun startMonitorInLidKwsMonitor(): Any {
        return modelService.start(monitorInLidKwsMonitor, false)
    }

    override fun stopMonitorInLidKwsMonitor(): Any {
        return modelService.stop(monitorInLidKwsMonitor)
    }

    /**
     * 语种无关关键词布控 - 语种无关关键词检索接口
     */
    override fun monitorInLidKwsMonitor(sourceId: String, inLidKws: List<InLidKws>): Any {
        val status = modelService.status(monitorInLidKwsMonitor)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            val dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
            val now = LocalDateTime.now()
            val startTime = now.atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val endTime = now.plusDays(1).atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val properties = mutableMapOf<String, Any>()
            properties["sourceID"] = sourceId
            properties["inLidKws"] = inLidKws
            val runletVo = RunletVo(monitorInLidKwsMonitor, listOf(FunctorVo("iInLidKwsIdentify", "iInLidKwsIdentify", properties)))
            val modelMissionVo = ModelMissionVo(listOf(runletVo))
            val missionVo = MissionVo(UUIDUtil.getID(), monitorInLidKwsMonitor, startTime, endTime, modelMissionVo, DiversionMissionVo(), "", "")
            missionService.submitMission(objectMapper.writeValueAsString(missionVo))
        } else {
            Error(ErrorCase.ERROR.case, "can not submit monitorInLidKwsMonitor mission, model is not running.")
        }
    }

    override fun unMonitorInLidKwsMonitor(id: String): Any {
        val status = modelService.status(monitorInLidKwsMonitor)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            missionService.deleteMission(id)
        } else {
            Error(ErrorCase.ERROR.case, "can not delete monitorInLidKwsMonitor mission, model is not running.")
        }
    }

    override fun startMonitorInAfpMonitor(): Any {
        return modelService.start(monitorInAfpMonitor, false)
    }

    override fun stopMonitorInAfpMonitor(): Any {
        return modelService.stop(monitorInAfpMonitor)
    }

    /**
     * 音频指纹布控 - 固定音频检索接口
     */
    override fun monitorInAfpMonitor(sourceId: String, afps: List<AudioFingerPrint>): Any {
        val status = modelService.status(monitorInAfpMonitor)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            val dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
            val now = LocalDateTime.now()
            val startTime = now.atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val endTime = now.plusDays(1).atZone(ZoneId.systemDefault()).format(dateTimeFormatter)
            val properties = mutableMapOf<String, Any>()
            properties["sourceID"] = sourceId
            properties["afps"] = afps
            val runletVo = RunletVo(monitorInAfpMonitor, listOf(FunctorVo("audioFingerPrintIdentify", "audioFingerPrintIdentify", properties)))
            val modelMissionVo = ModelMissionVo(listOf(runletVo))
            val missionVo = MissionVo(UUIDUtil.getID(), monitorInAfpMonitor, startTime, endTime, modelMissionVo, DiversionMissionVo(), "", "")
            missionService.submitMission(objectMapper.writeValueAsString(missionVo))
        } else {
            Error(ErrorCase.ERROR.case, "can not submit monitorInAfpMonitor mission, model is not running.")
        }
    }

    override fun unMonitorInAfpMonitor(id: String): Any {
        val status = modelService.status(monitorInAfpMonitor)
        return if (status is ModelState && status.status == ModelStatus.RUNNING) {
            missionService.deleteMission(id)
        } else {
            Error(ErrorCase.ERROR.case, "can not delete monitorInAfpMonitor mission, model is not running.")
        }
    }
}
