package com.datiip.rt.core

import com.datiip.rt.service.impl.ModelServiceImpl
import com.datiip.rt.vo.response.Error
import com.datiip.rt.vo.response.Response
import org.slf4j.LoggerFactory
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit

/**
 * 调试模型自动停止服务
 *
 * created by Xiao Zeng on 2020/11/25
 */
class CancelDebugModelScheduleTask : Runnable {

    companion object {
        // 异步消息队列
        val taskQueue = ConcurrentLinkedQueue<CancelDebugModelTask>()
    }

    private val logger = LoggerFactory.getLogger(CancelDebugModelScheduleTask::class.java)

    /**
     * 调试模型取消任务
     */
    class CancelDebugModelTask(
        // 待取消的模型id
        val modelID: String,
        // 取消的截止时间
        val cancelTimestamp: Long,
        // 取消的结果
        var result: Any = Response.OK,
        // 重试次数
        var retry: Int = 3
    ) {
        override fun equals(other: Any?): Boolean {
            if (other == null) {
                return false
            }
            if (other !is CancelDebugModelTask) {
                return false
            }
            if (modelID != other.modelID || cancelTimestamp != other.cancelTimestamp) {
                return false
            }
            return true
        }

        override fun hashCode(): Int {
            var result = modelID.hashCode()
            result = 31 * result + cancelTimestamp.hashCode()
            return result
        }
    }

    private val modelService = ModelServiceImpl()

    override fun run() {
        val currentTimeMillis = System.currentTimeMillis()
        // 找到任务到期，需要取消的任务集合
        val cancelList = taskQueue.filter { it.cancelTimestamp <= currentTimeMillis }.toList()
        // 对待取消的任务集合进行异步取消
        val futureList = cancelList.map {
            val completableFuture = CompletableFuture.supplyAsync {
                logger.info("debug model ${it.modelID} is expired, cancelling.")
                it.result = modelService.stop(it.modelID)
                it
            }
            completableFuture.join()
            completableFuture
        }
        // 批量获取调试模型的取消结果，超时30s
        val result = futureList.map { it.get(30, TimeUnit.SECONDS) }
        result.forEach {
            when (val cancelResult = it.result) {
                Response.OK -> {
                    // 取消成功，从队列将任务移除
                    logger.info("cancel debug job [${it.modelID}] successfully.")
                    taskQueue.remove(it)
                }
                Response.NOT_FOUND -> {
                    // 模型不存在，移除任务
                    logger.warn("cancel debug model failed, cause model [${it.modelID}] does not found.")
                    taskQueue.remove(it)
                }
                is Error -> {
                    // 取消时出现异常，重试次数-1
                    // 达到重试最大值，则丢弃任务
                    logger.warn("cancel debug model failed, cause ${cancelResult.message}")
                    it.retry--
                    if (it.retry <= 0) {
                        taskQueue.remove(it)
                    }
                }
            }
        }
    }
}
