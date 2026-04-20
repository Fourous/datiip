/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.netty.protocol

import java.io.Serializable
import java.net.InetSocketAddress

/**
 * created by Xiao Zeng on 2020/4/11
 */
class ChannelRegisterMessage(val modelID: String, val address: InetSocketAddress) : Serializable
