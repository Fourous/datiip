package com.datiip.rt.functor.dataflow.voice_v3.vpi

import com.datiip.rt.common.vo.voice.AudioFingerPrint

/**
 * created by YuKang Hu on 2022/5/13
 */
data class VoicePrintIdentifyRule(
    /**
     * 碰撞条件ID（可以理解成过滤条件的ID）
     */
    val missionID: String,
    /**
     * runlet名称
     */
    val runletName: String,
    /**
     * 算子名称
     */
    val functorName: String,

    /**
     * 引擎ID
     */
    val engineServiceIds: String, //B3DF980601FB812DE05011AC0200BD39
    /**
     * 需要提取的字段在流里面的index1
     */
    val index1: Int,
    /**
     * 需要提取的字段在流里面的index2
     */
    val index2: Int,
    /**
     * 引擎名称（引擎可以有多个选择，如汇智，烽火等）
     */
    val engine: String,
    /**
     * api接口地址
     */
    val apiUrl: String,

    /**
     * 语音url的地址
     */
    val voiceUrl: String,
    /**
     * 需要匹配的目标
     */
    val afps: List<AudioFingerPrint>
)
