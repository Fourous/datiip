/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All right reserved.
 ******************************************************************************/

package com.datiip.rt.vo.request

import com.fasterxml.jackson.databind.node.ObjectNode
import java.io.Serializable


/**
 * created by Xiao Zeng on 2020/5/14
 */
data class ModelVo(
    val id: String,
    val name: String,
    val parallelism: Int,
    val diversion: List<ObjectNode>,
    val inlets: List<InletVo>,
    val runlets: List<RunletVo>,
    val outlets: List<OutletVo>,
    val macroJson: String,
    val perParams: ObjectNode
) : Serializable
