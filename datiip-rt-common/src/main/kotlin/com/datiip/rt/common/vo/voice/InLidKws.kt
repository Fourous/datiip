package com.datiip.rt.common.vo.voice

/**
 * created by Xiao Zeng on 2020/12/18
 */
data class InLidKws(
    val taskId: String? = "",
    val ilid: String,
    var threshold: Float? = 80F
)
