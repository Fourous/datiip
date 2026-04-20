/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata.model

import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/9.
 */
data class Depends(val name: String, val stream: String) : Serializable
