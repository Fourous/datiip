package com.datiip.rt.functor.dataflow.math

import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/12/29
 */
class OperatorNode(val operator: Operator) : CalculateNode(), Serializable
