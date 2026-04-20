/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet.ice

import com.datiip.rt.functor.outlet.ice.chanel.Message
import com.datiip.rt.functor.outlet.ice.chanel.MessageData
import com.datiip.rt.functor.outlet.ice.client.ClientHelper
import org.slf4j.LoggerFactory

/**
 * ice客户端
 *
 * created by Xiao Zeng on 2020/4/15
 */
class IceClient private constructor() {
    private val logger = LoggerFactory.getLogger(IceClient::class.java)

    companion object {
        private val iceClient = IceClient()

        /**
         * 获取ice客户端实例
         */
        fun getInstance(): IceClient {
            return iceClient
        }
    }

    /**
     * 通过ice客户端发送回调信息
     *
     * @param address ice回调地址
     * @param message 回调信息
     */
    fun send(address: String, message: Message): Boolean {
        logger.info("开始同步通知 address=${address}")
        val client: ClientHelper = ClientHelper.getClient(address)
        val response: Message = client.call(message)
        logger.info("同步返回响应结果{}", response.content)
        return true
    }

    /**
     * 关闭ice客户端
     */
    fun close() {
        ClientHelper.close()
    }

    /**
     * 预警Ice服务中content参数常量
     */
    val functionName = "realTimeWarning"

    /**
     * 将数据转换成ice消息格式
     *
     * @param missionID 任务id
     * @param source 资源id
     * @param values 返回的数据
     * @param missionType 任务类型
     */
    fun convertToIceMessage(missionID: String, source: String, values: Map<String, Any>, missionType: String = ""): Message {
        val msg = Message()
        msg.content = buildResultXmlHead(missionID, missionType, source)
        msg.flag = 1
        msg.data = MessageData()
        msg.data.text = buildResultXmlBody(source, values)
        return msg
    }

    /**
     * 构建ice消息header
     *
     * @param missionID 任务id
     * @param missionType 任务类型
     * @param source 资源id
     */
    private fun buildResultXmlHead(missionID: String, missionType: String, source: String): String? {
        val headBuilder = StringBuilder("<request><business>")
        headBuilder.append(functionName).append("</business>")
                .append("<requesttype>result</requesttype>").append("<job><taskid>").append(missionID).append("</taskid>")
                .append("<tasktype>").append(missionType).append("</tasktype>")
                .append("<source>").append(source).append("</source>")
                .append("<category>").append(0).append("</category>")
                .append("</job></request>")
        return headBuilder.toString()
    }

    /**
     * 构建ice消息body
     *
     * @param source 资源id
     * @param values 返回的数据
     */
    private fun buildResultXmlBody(source: String, values: Map<String, Any>): String {
        val builder = StringBuilder("<message>")
        builder.append("<evttype>0</evttype>")
                .append("<alarmtype></alarmtype>")
                .append("<source>").append(source).append("</source>")
                .append("<datasets><dataset>")
        for ((key, value) in values) {
            val field = key.toLowerCase()
            builder.append("<").append(field).append("><![CDATA[")
                    .append(value.toString())
                    .append("]]></").append(field).append(">")
        }
        builder.append("</dataset></datasets></message>")
        return builder.toString()
    }
}
