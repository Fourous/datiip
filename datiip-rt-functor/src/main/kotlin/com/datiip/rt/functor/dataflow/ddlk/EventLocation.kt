/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/6/4
 */
class EventLocation : Serializable {
    var cgi: Cgi? = null
    var coord: Coord? = null
}
