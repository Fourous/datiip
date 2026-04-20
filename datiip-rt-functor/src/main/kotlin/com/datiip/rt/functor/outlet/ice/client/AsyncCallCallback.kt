/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet.ice.client

import com.datiip.rt.functor.outlet.ice.chanel.AMI_Channel_call
import com.datiip.rt.functor.outlet.ice.chanel.Message
import org.slf4j.LoggerFactory

/**
 * created by Xiao Zeng on 2020/4/15
 */
class AsyncCallCallback : AMI_Channel_call() {
    private var logger = LoggerFactory.getLogger(AsyncCallCallback::class.java)
    var isSuccess = false

    override fun ice_exception(ex: Exception?) {
        logger.info("AsyncCallCallback回调--客户端发送异常call")
    }

    override fun ice_response(__ret: Message) {
        logger.info("AsyncCallCallbackcc回调--客户端接收到消息call")
        val flag = __ret.flag
        val content = __ret.content
        if (277 == flag) {
            isSuccess = true
            logger.info("Ck回溯任务成功 SuccessCK taskId$content")
        } else {
            logger.info("集群撤控任务失败，TaskID" + content + "撤控失败返回编号flag" + flag)
        }
    }
}
