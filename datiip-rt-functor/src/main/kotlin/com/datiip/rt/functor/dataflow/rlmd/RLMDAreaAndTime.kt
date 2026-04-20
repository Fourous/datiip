package com.datiip.rt.functor.dataflow.rlmd

import java.util.HashSet

/**
 * created by ZhiHui Liu on 2020/8/13
 */
class RLMDAreaAndTime(
    var updateTime: Long,
    var cgiSubAreas: Set<RLMDSubArea> = HashSet<RLMDSubArea>(),
    var coordSubAreas: Set<RLMDSubArea> = HashSet<RLMDSubArea>()
)
