package com.datiip.rt.core

import org.apache.flink.api.common.JobSubmissionResult
import org.apache.flink.runtime.jobgraph.JobGraph
import org.apache.flink.runtime.jobgraph.JobStatus
import java.io.Closeable

/**
 * flink job管理接口
 */
interface JobMgr : Closeable{

    /**
     * 提交flink jobGraph
     *
     * @param jobGraph flink job描述信息
     */
    fun submitJob(jobGraph: JobGraph): JobSubmissionResult

    /**
     * 获取模型状态
     *
     * @param jobID flink job id
     */
    fun getJobStatus(jobID: String): JobStatus

    /**
     * 停止模型
     *
     * @param jobID flink job id
     */
    fun cancelJob(jobID: String)

    /**
     * 停止模型并保存flink状态
     *
     * @param jobID flink job id
     * @param savepointDir flink状态保存位置
     */
    fun cancelJobWithSavepoint(jobID: String, savepointDir: String)

    /**
     * 关闭flink job管理客户端
     */
    fun shutdown()

    fun getApplicationId(): String

    fun getAddress(): String

    fun getJMPort(): String

    fun getRestPort(): String

    fun getNumberTaskManagers(): Int

    fun getJobManagerMemoryMB(): Int

    fun getTaskManagerMemoryMB(): Int

    fun getSlotsPerTaskManager(): Int

    fun getQueue(): String

    fun getAppName(): String

    fun killCluster()

}
