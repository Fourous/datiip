/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata.model

import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/10.
 */
data class Datalake(val name: String, val type: String, val properties: Map<String, Any>) : Serializable
