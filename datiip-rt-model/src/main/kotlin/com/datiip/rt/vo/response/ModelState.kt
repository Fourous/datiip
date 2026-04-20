/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.vo.response

data class ModelState(
    val modelID: String,
    val modelName: String,
    val status: ModelStatus,
    val message: String,
    val missions: List<MissionState>
)
