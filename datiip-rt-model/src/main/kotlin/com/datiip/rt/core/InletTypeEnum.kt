package com.datiip.rt.core

import com.datiip.rt.metadata.model.Deserializer

/**
 * kafka输入算子类型枚举
 *
 * created by Xiao Zeng on 2020/8/10
 */
enum class InletTypeEnum(
    // 类型名称
    val type: String,
    // 反序列化方式
    val deserializer: Deserializer
) {
    DIVERSION("diversion-inlet", Deserializer("diversionLine", mapOf())),
    ORIGIN("origin-inlet", Deserializer("line", mapOf("csplit" to "|++|"))),
    RESULT("result-inlet", Deserializer("rtResultLine", mapOf()));

    companion object {
        fun parse(type: String): InletTypeEnum {
            return values().firstOrNull { it.type == type }
                ?: throw IllegalArgumentException("unknown inlet type: $type")
        }
    }
}
