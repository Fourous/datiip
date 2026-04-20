/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.async

import java.util.function.Consumer

/**
 * created by Xiao Zeng on 2020/7/7
 */
class ModelMessage(
    // 模型ID
    val modelID: String,
    // 异步指令
    val action: Action,
    // 重试次数，每次重试失败消息会再次进入队列，超过重试次数的指令将被丢弃
    var retryCount: Int = 0
) {

    /**
     * 执行指令
     *
     * @param consumer 指令接收者
     */
    fun execute(consumer: Consumer<ModelMessage>) {
        consumer.accept(this)
    }

    override fun toString(): String {
        return "{\"modelID\": $modelID, \"action\": $action, \"retryCount\": $retryCount}"
    }
}
