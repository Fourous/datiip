/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All right reserved.
 ******************************************************************************/

package com.datiip.rt.vo.request

import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/5/14
 */
class InletVo(
    val name: String,
    val type: String,
    val splitter: String? = "",
    val parallelism: Int,
    val resources: List<String>
) : Serializable
