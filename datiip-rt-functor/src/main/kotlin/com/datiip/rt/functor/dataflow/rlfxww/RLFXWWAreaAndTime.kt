package com.datiip.rt.functor.dataflow.rlfxww

/**
 * created by YuKang Hu on 2020/7/30
 */
class RLFXWWAreaAndTime(
    var updateTime: Long,
    var coreAreas: MutableSet<String>,
    var extendedAreas: Set<String>?,
    var directionFlowMap: RLFXWWAggregateResult?
)
