/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.async

/**
 * created by Xiao Zeng on 2020/7/7
 */
enum class Action {
    // 模型启动指令
    START,

    // 模型停止指令
    STOP,

    // 模型重启指令，相当于STOP AND START
    RESTART,

    // 模型调试指令
    DEBUG
}
