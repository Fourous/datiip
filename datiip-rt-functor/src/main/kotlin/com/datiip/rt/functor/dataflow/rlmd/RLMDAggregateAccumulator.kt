package com.datiip.rt.functor.dataflow.rlmd

import java.util.HashMap

/**
 * created by ZhiHui Liu on 2020/8/13
 */
class RLMDAggregateAccumulator {
    var cgiAreaMap: MutableMap<String, Int> = HashMap()
    var coordAreaMap: MutableMap<String, Int> = HashMap()
    override fun equals(o: Any?): Boolean {
        return false
    }
}
