/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata.model

import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/10.
 */
data class Serializer(val name: String, val properties: MutableMap<String, Any>) : Serializable
