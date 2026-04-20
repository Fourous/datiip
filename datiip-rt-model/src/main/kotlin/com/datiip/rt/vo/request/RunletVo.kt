/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All right reserved.
 ******************************************************************************/

package com.datiip.rt.vo.request

import com.datiip.rt.metadata.model.Depends
import com.fasterxml.jackson.databind.node.ObjectNode
import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/5/14
 */
data class RunletVo(
    val name: String,
    val type: String,
    val parallelism: Int,
    val depends: List<Depends>,
    val functors: List<ObjectNode>,
    val metricEnable: Boolean = false
) : Serializable
