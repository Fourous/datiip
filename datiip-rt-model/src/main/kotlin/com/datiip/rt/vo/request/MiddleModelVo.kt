/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All right reserved.
 ******************************************************************************/

package com.datiip.rt.vo.request

import java.io.Serializable


/**
 * created by Xiao Zeng on 2020/5/14
 */
data class MiddleModelVo(
    val targetRunletName: String,
    val targetStreamName: String,
    val inlets: List<InletVo>,
    val runlets: List<RunletVo>
) : Serializable
