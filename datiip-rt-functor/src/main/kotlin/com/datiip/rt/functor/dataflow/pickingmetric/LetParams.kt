package com.datiip.rt.functor.dataflow.pickingmetric

/**
 * @ClassName LetParams
 * @Description
 * @Author huyukang
 * @Date 2021/11/2  14:52
 **/
data class LetParams(
    val letName: String,
    val letType: String
) {
    override fun toString(): String {
        return "LetParams(letName='$letName', letType='$letType')"
    }
}
