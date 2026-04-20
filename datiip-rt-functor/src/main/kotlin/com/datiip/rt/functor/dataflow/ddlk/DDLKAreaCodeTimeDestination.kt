package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord

/**
 * created by YuKang Hu on 2020/7/21
 */
class DDLKAreaCodeTimeDestination(
    var curArea: String,
    var atDestination: Boolean,
    var coord: Coord,
    var captureTime: Long,
    var areaCode: String,
    var cgi: Cgi
)
