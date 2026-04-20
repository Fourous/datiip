/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.entity

import java.util.Date


/**
 * Created by lengwh on 2020-4-17.
 */
class MissionEntity {

    constructor() {

    }

    constructor(missionID: String) {
        this.missionID = missionID
    }

    var id: String? = null
    lateinit var missionID: String
    var modelID: String? = null
    var missionJson: String? = null
    var missionStatus: String? = null
    var createTime: Date? = null
    var updateTime: Date? = null
    var startTime: Date? = null
    var endTime: Date? = null
    var count: Int? = null
    var userID: String? = null
}
