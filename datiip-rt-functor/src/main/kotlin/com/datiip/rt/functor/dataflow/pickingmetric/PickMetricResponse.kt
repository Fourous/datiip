package com.datiip.rt.functor.dataflow.pickingmetric

/**
 * @ClassName PickMetricResponse
 * @Description
 * @Author huyukang
 * @Date 2021/10/18  10:59
 **/

data class PickMetricResponse(
    val dataRunner: String,
    val areaCode: String,
    val jobType: String,
    val dbId: String,
    val letParams: LetParams,
    val spcode: String,
    val network: String
) {
    override fun toString(): String {
        return "PickMetricResponse(dataRunner='$dataRunner', areaCode='$areaCode', jobType='$jobType', dbId='$dbId', letParams=$letParams, spcode='$spcode', network='$network')"
    }
}
