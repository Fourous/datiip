/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.netty.protocol

import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/4/12
 */
class StateResponseMessage(val state: State, val result: String) : Serializable {


    /**
     * 返回结果状态枚举
     */
    enum class State(var value: Int) {
        /**
         * 请求成功
         */
        SUCCESS(200),

        /**
         * 请求失败
         */
        FAIL(400);
    }

    companion object {
        fun success(result: String): StateResponseMessage {
            return StateResponseMessage(State.SUCCESS, result)
        }

        fun failure(result: String): StateResponseMessage {
            return StateResponseMessage(State.FAIL, result)
        }
    }

    override fun toString(): String {
        return "{\"state\": $state, \"result\": $result}"
    }
}
