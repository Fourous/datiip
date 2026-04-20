package com.datiip.rt.functor.dataflow.voiceInLidKws

/**
 * created by YuKang Hu on 2021/5/19
 */
data class InLidKwsRule (
    val missionID: String,
    val engine: String,
    val engineUrl: String,
    val indexA: Int,
    val indexB: Int,
    val inLidKws: List<InLidKwsPrint>
){

}
