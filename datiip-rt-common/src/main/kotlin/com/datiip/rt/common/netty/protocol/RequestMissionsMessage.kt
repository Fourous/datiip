package com.datiip.rt.common.netty.protocol

import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/7/21
 */
class RequestMissionsMessage(
    val messageID: String,
    val modelID: String,
    val missions: MutableSet<String> = mutableSetOf()
) : Serializable {
    override fun toString(): String {
        return "{messageID: $messageID, modelID: $modelID, missions: ${missions.joinToString("<")}}"
    }
}
