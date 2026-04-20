package com.datiip.rt.svr.util

import java.util.*

/**
 * created by Xiao Zeng on 2020/12/23
 */
object UUIDUtil {
    /**
     * 用于生成UUID
     */
    fun getID(): String {
        return UUID.randomUUID().toString().replace("-", "")
    }
}
