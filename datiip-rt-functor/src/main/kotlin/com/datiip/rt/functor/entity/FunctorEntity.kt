/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.entity

/**
 * tb_functor数据库实体
 */
class FunctorEntity {
    constructor() {

    }

    constructor(engName: String, type: String) {
        this.engName = engName
        this.type = type
    }

    lateinit var engName: String
    lateinit var type: String
    var className: String? = null
    var chName: String? = null
    var description: String? = null
    var functorSchema: String? = null
    // 仅用于insertOrUpdate时的判断，无其他意义
    var count: Int? = null
    // 算子是否对外可见，即通过functor管理接口能否查询到
    var functorVisible: String = "1"
}
