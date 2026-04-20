/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.vo.response

data class ModelInfo(
    val modelID: String,
    val modelName: String,
    val missionNum: Int,
    val status: ModelStatus
)
