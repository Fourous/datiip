/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.vo.mission

import java.io.Serializable

/**
 * Created by lengwh on 2020-4-17.
 */
class DiversionMissionVo : Serializable {
    val labels = listOf<String>()
    val resources = listOf<String>()
    val conditions = listOf<Map<String, Any>>()
}
