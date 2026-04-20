/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.entity

import java.util.Date


class ModelEntity {

    constructor() {

    }

    constructor(modelID: String) {
        this.modelID = modelID
    }


    var id: String? = null
    lateinit var modelID: String
    var applicationId: String? = null
    var modelName: String? = null
    var parallelism: Int? = null
    var modelStatus: String? = null
    var modelJson: String? = null
    var jobID: String? = null
    var createTime: Date? = null
    var updateTime: Date? = null
    var createUser: String? = null
    var startUser: String? = null
    var stopUser: String? = null
    var count: Int? = null
    var missionList: List<MissionEntity>? = null
    var macroJson: String? = null
    var perParams: String? = null
}
