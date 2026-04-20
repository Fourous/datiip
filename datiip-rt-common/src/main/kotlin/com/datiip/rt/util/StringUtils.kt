package com.datiip.rt.util

import java.util.*

object StringUtils {

    fun isEmpty(value: String?): Boolean {
        return value == null || "" == value.trim { it <= ' ' } || "null" == value.trim { it <= ' ' }
            .toLowerCase(Locale.ROOT)
    }

}
