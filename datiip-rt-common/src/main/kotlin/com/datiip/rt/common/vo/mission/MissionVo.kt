/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.vo.mission

import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/5/6
 */
class MissionVo : Serializable {
    var id: String = ""
    var modelID: String = ""
    var startTime: String = ""
    var endTime: String = ""
    var modelMission: ModelMissionVo = ModelMissionVo()
    var diversionMission: DiversionMissionVo = DiversionMissionVo()
    var notify: String = ""
    var userID: String = ""

    constructor(id: String, modelID: String, startTime: String, endTime: String, modelMission: ModelMissionVo, diversionMission: DiversionMissionVo, notify: String, userID: String) {
        this.id = id
        this.modelID = modelID
        this.startTime = startTime
        this.endTime = endTime
        this.modelMission = modelMission
        this.diversionMission = diversionMission
        this.notify = notify
        this.userID = userID
    }
}
