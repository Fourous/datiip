/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/6/4
 */
class Cgi : Serializable {
    var net = ""
    var lac = ""
    var ci = ""
    var sid = ""
    var nid = ""

    constructor() {}

    constructor(net: String, type: String, value: String) {
        this.net = net
        when (type) {
            "LAC" -> lac = value
            "CI" -> ci = value
            "LACCI" -> {
                val values = value.split("-").toTypedArray()
                lac = values[0]
                ci = values[1]
            }
            "BSID" -> {
                val values = value.split("-").toTypedArray()
                sid = values[0]
                nid = values[1]
                ci = values[2]
            }
        }
    }


    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Cgi) return false
        if (net != other.net) return false
        if (lac != other.lac) return false
        if (ci != other.ci) return false
        if (sid != other.sid) return false
        return nid == other.nid
    }

    override fun hashCode(): Int {
        var result = lac.hashCode()
        result = 31 * result + ci.hashCode()
        result = 31 * result + sid.hashCode()
        result = 31 * result + nid.hashCode()
        result = 31 * result + net.hashCode()
        return result
    }

    override fun toString(): String {
        return net + "_" + lac + "_" + ci + "_" + nid + "_" + sid
    }

    companion object {
        fun fromString(cgiString: String): Cgi {
            val items = cgiString.split("_").dropLastWhile { it.isEmpty() }.toTypedArray()
            val cgi = Cgi()
            cgi.net = items[0]
            cgi.lac = items[1]
            cgi.ci = items[2]
            cgi.nid = items[3]
            cgi.sid = items[4]
            return cgi
        }
    }
}
