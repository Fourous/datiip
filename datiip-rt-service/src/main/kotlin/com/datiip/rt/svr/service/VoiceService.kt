package com.datiip.rt.svr.service

import com.datiip.rt.common.vo.voice.AudioFingerPrint
import com.datiip.rt.common.vo.voice.InLidKws
import com.datiip.rt.common.vo.voice.Keyword
import com.datiip.rt.common.vo.voice.LidMonitor
import com.datiip.rt.common.vo.voice.MonitorTarget
import com.datiip.rt.common.vo.voice.VoicePrint

/**
 * created by Xiao Zeng on 2020/12/18
 */
interface VoiceService {

    /**
     * 启动声纹布控模型
     */
    fun startMonitorVPMonitor(): Any
    /**
     * 停止声纹布控模型
     */
    fun stopMonitorVPMonitor(): Any
    /**
     * 声纹布控 - 声纹比对接口
     * 提交声纹布控任务
     *
     * @param sourceId 数据源
     * @param vps 声纹对象列表
     */
    fun monitorVPMonitor(sourceId: String, vps: List<VoicePrint>): Any
    /**
     * 删除指定的声纹布控任务
     */
    fun unMonitorVPMonitor(id: String): Any

    /**
     * 启动目标号码语音订阅模型
     */
    fun startMonitorTarget(): Any
    /**
     * 停止目标号码语音订阅模型
     */
    fun stopMonitorTarget(): Any
    /**
     * 目标号码语音订阅 - 过滤
     * 提交目标号码语音订阅任务
     *
     * @param sourceId 数据源
     * @param targets 对象列表
     */
    fun monitorTarget(sourceId: String, targets: List<MonitorTarget>): Any
    /**
     * 删除指定的目标号码语音订阅任务
     */
    fun unMonitorTarget(id: String): Any

    /**
     * 启动特定语种语音订阅模型
     */
    fun startMonitorLidMonitor(): Any
    /**
     * 停止特定语种语音订阅模型
     */
    fun stopMonitorLidMonitor(): Any
    /**
     * 特定语种语音订阅 - 过滤
     * 提交特定语种语音订阅任务
     *
     * @param sourceId 数据源
     * @param targets 对象列表
     */
    fun monitorLidMonitor(sourceId: String, targets: List<LidMonitor>): Any
    /**
     * 删除指定的特定语种语音订阅任务
     */
    fun unMonitorLidMonitor(id: String): Any

    /**
     * 启动语音关键词布控模型
     */
    fun startMonitorKwsMonitor(): Any
    /**
     * 停止语音关键词布控模型
     */
    fun stopMonitorKwsMonitor(): Any
    /**
     * 语音关键词布控 - 过滤
     * 提交语音关键词布控任务
     *
     * @param sourceId 数据源
     * @param kws 布控对象列表
     */
    fun monitorKwsMonitor(sourceId: String, kws: List<Keyword>): Any
    /**
     * 删除指定的语音关键词布控任务
     */
    fun unMonitorKwsMonitor(id: String): Any

    /**
     * 启动语种无关关键词布控模型
     */
    fun startMonitorInLidKwsMonitor(): Any
    /**
     * 停止语种无关关键词布控模型
     */
    fun stopMonitorInLidKwsMonitor(): Any
    /**
     * 语种无关关键词布控 - 语种无关关键词检索接口
     * 提交语种无关关键词布控任务
     *
     * @param sourceId 数据源
     * @param inLidKws 布控对象列表
     */
    fun monitorInLidKwsMonitor(sourceId: String, inLidKws: List<InLidKws>): Any
    /**
     * 删除指定的语种无关关键词布控任务
     */
    fun unMonitorInLidKwsMonitor(id: String): Any

    /**
     * 启动音频指纹布控模型
     */
    fun startMonitorInAfpMonitor(): Any
    /**
     * 停止音频指纹布控模型
     */
    fun stopMonitorInAfpMonitor(): Any
    /**
     * 音频指纹布控 - 固定音频检索接口
     * 提交音频指纹布控任务
     *
     * @param sourceId 数据源
     * @param afps 布控对象列表
     */
    fun monitorInAfpMonitor(sourceId: String, afps: List<AudioFingerPrint>): Any
    /**
     * 删除指定的音频指纹布控任务
     */
    fun unMonitorInAfpMonitor(id: String): Any
}
