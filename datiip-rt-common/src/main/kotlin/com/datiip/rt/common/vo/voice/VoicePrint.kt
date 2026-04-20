package com.datiip.rt.common.vo.voice

/**
 * created by Xiao Zeng on 2020/12/18
 */
data class VoicePrint(
    val taskId: String,
    val vpId: String,
    var threshold: Float? = 80F
)
