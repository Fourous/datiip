package com.datiip.rt.functor.dataflow.tongzhu

/**
 * created by YuKang Hu on 2020/8/10
 */
class TongZhuCondition(
    var tongzhu: String?
) {
    var threashold: Int = 3

    init {
        if (tongzhu != null) {
            threashold = Integer.parseInt(tongzhu)
        }
    }
}
