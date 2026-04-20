package com.datiip.rt.functor.dataflow.filter

import com.fasterxml.jackson.databind.node.ArrayNode
import java.io.Serializable


open class FilterCondition(
    val rules: ArrayNode
) : Serializable
