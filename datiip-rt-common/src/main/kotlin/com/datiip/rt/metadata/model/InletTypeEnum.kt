/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata.model

/**
 * created by Xiao Zeng on 2020/8/10
 * 输入源类型（分流类型，原始类型，结果类型）
 */
enum class InletTypeEnum(val type: String, var deserializer: Deserializer) {
    DIVERSION("diversion-inlet", Deserializer("diversionLine", mapOf())),
    ORIGIN("origin-inlet", Deserializer("line", mapOf("csplit" to "|++|"))),
    RESULT("result-inlet", Deserializer("rtResultLine", mapOf()));

    companion object {
        fun parse(type: String): InletTypeEnum {
            return values().first { it.type == type }
        }
    }
}
