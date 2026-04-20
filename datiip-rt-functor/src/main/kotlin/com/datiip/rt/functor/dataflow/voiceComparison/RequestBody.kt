package com.datiip.rt.functor.dataflow.voiceComparison

/**
 * created by YuKang Hu on 2021/4/24
 */
data class RequestBody(
    /* 比对引擎类型，不传选择默认引擎进行比对 */
    val engineServiceIds: String? = "B9B5B03DA8441E57E0530936A8C01D92",
    /* voiceKeyA对应的sourceIdA,当对象类型为语音时有效 */
    val sourceIdA: String,
    /* voiceKeyB对应的sourceIdB,当对象类型为语音时有效 */
    val sourceIdB: String? = "",
    /* voiceKeyA */
    val keysA: String,
    /* voiceKeyB */
    val keysB: String,
    /* voiceKeyA的类型,voice-语音;voiceprint-声纹;number-号码 */
    val typeA: String? = "voice",
    /* voiceKeyB的类型,voice-语音;voiceprint-声纹;number-号码 */
    val typeB: String? = "voiceprint"
) {
    override fun toString(): String {
        return "RequestParam(engineServiceIds='$engineServiceIds', sourceIdA='$sourceIdA', sourceIdB='$sourceIdB', keysA='$keysA', keysB='$keysB', typeA='$typeA', typeB='$typeB')"
    }
}
