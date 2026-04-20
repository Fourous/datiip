/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

/**
 * created by Xiao Zeng on 2020/6/4
 */
class CgiArea(
    areaID: String,
    private var coreCgis: Set<Cgi>,
    private var bufferCgis: Set<Cgi>
) : BaseArea(areaID) {

    fun isInCoreArea(cgi: Cgi): Boolean {
        return coreCgis.contains(cgi)
    }

    fun isInBufferArea(cgi: Cgi): Boolean {
        return bufferCgis.contains(cgi)
    }
}
