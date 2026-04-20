/*******************************************************************************
 * Copyright (c) 2014. Datiip. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.async.jdbc.utils

/**
 * Created by YowWei Zhang on 2014/8/1.
 */

class StringValueBuilder : ValueBuilder<String> {
    override fun fromString(sValue: String): String? {
        return sValue
    }
}

class ListKV(val member: List<String>) {
    override fun toString(): String {
        return member.joinToString(",")
    }
}

class ListValueBuilder(val size: Int) : ValueBuilder<ListKV> {
    private val splitRegx = ",".toRegex()

    override fun fromString(sValue: String): ListKV? {
        val info = sValue.split(splitRegx)
        if (info.size >= size) {
            return ListKV(info.subList(0, size))
        }

        return null
    }
}
