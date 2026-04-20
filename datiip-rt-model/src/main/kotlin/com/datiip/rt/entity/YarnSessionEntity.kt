package com.datiip.rt.entity

import java.util.*

/**
 * yarn session 实体
 *
 * created by YuKang Hu on 2021/6/3
 */
class YarnSessionEntity {

    constructor() {

    }

    constructor(modelID: String) {
        this.modelID = modelID
    }


    var id: String? = null
    lateinit var modelID: String
    var applicationId: String? = null
    var jm: Int? = null
    var tm: Int? = null
    var containerNum: Int? = null
    var slot: Int? = null
    var queue: String? = null
    var appName: String? = null
    var adress: String? = null
    var jmPort: String? = null
    var restPort: String? = null
    var createTime: Date? = null
    var updateTime: Date? = null
    var createUser: String? = null
    var startUser: String? = null
    var stopUser: String? = null
    var count: Int? = null
}
