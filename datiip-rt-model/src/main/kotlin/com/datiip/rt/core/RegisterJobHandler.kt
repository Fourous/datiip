package com.datiip.rt.core

import com.datiip.rt.vo.request.ModelVo
import com.datiip.rt.vo.response.Response
import org.apache.commons.lang3.exception.ExceptionUtils
import org.slf4j.LoggerFactory

/**
 * 模型注册逻辑
 * 根据接收到的模型json，根据节点信息与连接关系，能够成功构建flink JobGraph则认为创建成功，否则创建失败
 *
 * created by Xiao Zeng on 2020/11/13
 */
class RegisterJobHandler(model: ModelVo) : JobHandler(model) {

    private val logger = LoggerFactory.getLogger(ModelJobHandler::class.java)

    override fun invoke(): Response {
        try {
            // 构建inlet输入
            invokeInlets()
            // 构建runlet计算算子
            invokeRunlets()
            // 构建outlet输出
            invokeOutlets()
            // 生成JobGraph
            generateJobGraph()
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            clean()
            throw e
        }
        return Response.OK
    }

    override fun clean() {
        // do nothing
    }
}

