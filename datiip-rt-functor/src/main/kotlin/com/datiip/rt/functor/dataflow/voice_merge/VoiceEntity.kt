package com.datiip.rt.functor.dataflow.voice_merge

data class VoiceEntity(
    val sid: String,
    val begintime: Long,
    val usernum: String?,
    val relatenum: String?,
    val callduration: String?,
    val haflag: String?,
    val calltype: String?,
    val voice_keya: String?,
    var voice_keyb: String?,
    val voice_seq: String?,
    val voice_end_flag: String?,
    val homearea: String?,
    val relatearea:String?,
    val insertTime: Long
) {
    override fun toString(): String {
        return "VoiceEntity{sid=$sid begintime=$begintime usernum=$usernum relatenum=$relatenum " +
            "callduration=$callduration haflag=$haflag calltype=$calltype voice_keya=$voice_keya " +
            "voice_keyb=$voice_keyb voice_seq=$voice_seq voice_end_flag=$voice_end_flag " +
            "homearea=$homearea relatearea=$relatearea insertTime=$insertTime}"
    }
}
