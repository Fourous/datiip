/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.netty.protocol

import java.io.Serializable

/**
 * Created by lengwh on 2020-4-21.
 */
class DiversionMessageOfMission : Serializable {
    var id: String = ""
    var modelID: String = ""
    var option: String = ""
    var labels = listOf<String>()
    var conditions = listOf<Map<String, Any>>()
}
