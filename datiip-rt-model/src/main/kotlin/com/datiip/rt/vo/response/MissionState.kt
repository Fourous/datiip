/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.vo.response

data class MissionState(
    val missionID: String,
    val status: MissionStatus,
    val message: String
)
