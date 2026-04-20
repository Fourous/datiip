package com.datiip.rt.functor.dataflow.voiceAudioFinger

/**
 * created by YuKang Hu on 2021/5/20
 */
class AudioFingerRule(
    val missionID: String,
    val engine: String,
    val engineUrl: String,
    val indexA: Int,
    val indexB: Int,
    val afps: List<AudioFingerPrint>
)
