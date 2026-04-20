/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.netty.protocol

import com.datiip.rt.common.vo.mission.RunletVo

/**
 * Created by lengwh on 2020-4-21.
 */
class ModelMessageOfMission {
    var id: String = ""
    var modelID: String = ""
    var option: String = ""
    var runlets: List<RunletVo> = listOf()

    override fun toString(): String {
        return "ModelMessageOfMission{id=$id modelID=$modelID option=$option runlets=$runlets}"
    }
}
