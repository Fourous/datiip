/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.ctl.entity

/**
 * created by Xiao Zeng on 2020/5/6
 */
data class ModelAction(
    /* 模型ID，指定模型存在时会执行对应的action指令*/
    val modelID: String,
    /* start指令会启动对应的模型，stop指令会停止对应的模型 */
    val action: String
) {

    override fun toString(): String {
        return "{modelID:${modelID}, action:$action}"
    }
}
