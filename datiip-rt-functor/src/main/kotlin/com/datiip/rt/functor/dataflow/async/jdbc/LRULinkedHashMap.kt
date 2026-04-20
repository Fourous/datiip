/*******************************************************************************
 * Copyright (c) 2019. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.site.util.quickkv

import java.util.LinkedHashMap

/**
 * Created by YouWei Zhang on 2019/10/31.
 */
class LRULinkedHashMap<K, V>(private val capacity: Int) :
        LinkedHashMap<K, V>((capacity / 0.75f + 1).toInt(), 0.75f, true) {

    override fun removeEldestEntry(eldest: MutableMap.MutableEntry<K, V>?): Boolean {
        return size > capacity
    }
}
