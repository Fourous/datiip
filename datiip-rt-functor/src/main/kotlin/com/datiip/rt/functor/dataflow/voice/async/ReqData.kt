package com.datiip.rt.functor.dataflow.voice.async

/**
 * created by Xiao Zeng on 2020/12/15
 */
data class ReqData(
    /* 操作id, 必填 */
    val opid: String,
    /* 引擎厂家名称, 必填 */
    val engine: String,
    /* 待识别目标集, 必填 */
    val source: List<ReqFile>,
    /* 比对目标集, 必填 */
    val target: List<ReqFile>
) {
    override fun toString(): String {
        return "ReqData(opid='$opid', engine='$engine', source=$source, target=$target)"
    }
}
