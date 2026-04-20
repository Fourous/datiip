package com.datiip.rt.functor.dataflow.state

/**
 * created by Xiao Zeng on 2020/11/16
 */
object StateStrategyFactory {

    fun getStrategy(stateEnum: StateEnum, properties: Map<String, Any>, indices: List<Int>, modelID: String, keyIndex: Int): StateStrategy {
        return when (stateEnum) {
            StateEnum.VALUE -> LastValue(properties, indices, modelID, keyIndex)
            StateEnum.COLLECTION -> ValueCollection(properties, indices, modelID, keyIndex)
        }
    }
}
