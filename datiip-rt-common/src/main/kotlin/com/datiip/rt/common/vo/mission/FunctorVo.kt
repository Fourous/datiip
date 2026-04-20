/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.vo.mission

/**
 * Created by lengwh on 2020-4-17.
 */
class FunctorVo(
    val name: String,
    val functor: String,
    val properties: Map<String, Any> = mapOf()
) {
    override fun toString(): String {
        return "FunctorVo{name=$name functor=$functor properties=$properties}"
    }
}
