package com.datiip.rt.functor.dataflow.voice.async

/**
 * created by Xiao Zeng on 2020/12/15
 */
data class RespError(
    val error_id: String? = "", // 错误码，非必填
    val error_msg: String? = "" // 错误信息，非必填
) {
    override fun toString(): String {
        return "RespError(error_id='$error_id', error_msg='$error_msg')"
    }
}
