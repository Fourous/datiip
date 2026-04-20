/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics.window

/**
 * created by Xiao Zeng on 2020/9/1
 */
enum class WindowTypeEnum {
    /**
     * 滑动窗口
     */
    SLIDING,

    /**
     * 翻滚窗口
     */
    TUMBLING,

    /**
     * 会话窗口
     */
    SESSION,

    /**
     * 全局窗口
     */
    GLOBAL
}
