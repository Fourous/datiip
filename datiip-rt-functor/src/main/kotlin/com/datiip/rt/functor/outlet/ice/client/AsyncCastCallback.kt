/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet.ice.client

import com.datiip.rt.functor.outlet.ice.chanel.AMI_Channel_cast
import org.slf4j.LoggerFactory

/**
 * created by Xiao Zeng on 2020/4/15
 */
class AsyncCastCallback : AMI_Channel_cast() {
    private var logger = LoggerFactory.getLogger(AsyncCastCallback::class.java)

    override fun ice_exception(ex: Exception?) {
        logger.info("回调--客户端发送异常cast")
    }

    override fun ice_response() {
        logger.info("回调--客户端接收到消息cast")
    }
}
