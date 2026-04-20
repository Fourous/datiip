package com.datiip.rt.functor.dataflow.inoutmbqyjj

import java.util.concurrent.ConcurrentHashMap

/**
 * created by YuKang Hu on 2020/7/28
 */
class MBQYJJTimeAndType {
    var tuples: MutableMap<String, MBQYJJAreaCollectorVo> = ConcurrentHashMap()
    var condition: MBQYJJCondition? = null
}
