/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.entity

/**
 * tb_functor_type数据库实体
 */
class FunctorTypeEntity {

    constructor() {

    }

    constructor(type: String) {
        this.type = type
    }

    lateinit var type: String
    var chName: String? = null
}
