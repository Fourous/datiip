package com.datiip.rt.core

import com.datiip.rt.common.config.ApplicationConfig
import org.apache.flink.api.common.JobID
import org.apache.flink.api.common.JobSubmissionResult
import org.apache.flink.client.deployment.ClusterSpecification
import org.apache.flink.client.program.rest.RestClusterClient
import org.apache.flink.configuration.Configuration
import org.apache.flink.configuration.JobManagerOptions
import org.apache.flink.configuration.TaskManagerOptions
import org.apache.flink.runtime.jobgraph.JobGraph
import org.apache.flink.runtime.jobgraph.JobStatus
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

/**
 * 独立部署集群任务管理
 */
class StandaloneJobMgr : JobMgr {

    companion object {
        /**
         * flink jobmanager配置
         */
        private var flinkConfig: Configuration = Configuration().apply {
            this.addAll(ApplicationConfig.flinkConfig)
        }

        /**
         * 安全认证管理器
         */
        private val securityMgr: SecurityMgr = if (ApplicationConfig.flinkSecurityMod == "kerberos") {
            KerberosMgr()
        } else {
            UnSecureMgr()
        }
    }

    /**
     * flink rest cluster client
     */
    private val restClusterClient: RestClusterClient<String>

    init {
        // 安全认证
        securityMgr.login()
        // 创建连接
        restClusterClient = RestClusterClient(flinkConfig, ApplicationConfig.flinkApplicationID)
        // 设置集群模型为分离模式（非session模型）
        restClusterClient.isDetached = true
    }

    override fun submitJob(jobGraph: JobGraph): JobSubmissionResult {
        try {
            securityMgr.login()
            return restClusterClient.submitJob(jobGraph, this::class.java.classLoader)
        } catch (ex: Exception) {
            throw ex
        }
    }

    override fun getJobStatus(jobID: String): JobStatus {
        try {
            securityMgr.login()
            return restClusterClient.getJobStatus(JobID.fromHexString(jobID))[1, TimeUnit.MINUTES] as JobStatus
        } catch (ex: Exception) {
            throw ex
        }
    }

    override fun cancelJob(jobID: String) {
        try {
            securityMgr.login()
            restClusterClient.cancel(JobID.fromHexString(jobID))
        } catch (ex: Exception) {
            throw ex
        }
    }

    override fun cancelJobWithSavepoint(jobID: String, savepointDir: String) {
        try {
            securityMgr.login()
            restClusterClient.cancelWithSavepoint(JobID.fromHexString(jobID), savepointDir)
        } catch (ex: Exception) {
            throw ex
        }
    }

    override fun shutdown() {
        restClusterClient.shutdown()
    }

    override fun getApplicationId(): String {
        return restClusterClient.clusterId
    }

    override fun getAddress(): String {
        val flinkConfiguration = restClusterClient.flinkConfiguration
        return flinkConfiguration.getString(JobManagerOptions.ADDRESS)
    }

    override fun getJMPort(): String {
        val connectionInfo = restClusterClient.clusterConnectionInfo
        return connectionInfo.port.toString()
    }

    override fun getRestPort(): String {
        val flinkConfiguration = restClusterClient.flinkConfiguration
        return flinkConfiguration.getInteger(JobManagerOptions.PORT).toString()
    }

    override fun getNumberTaskManagers(): Int {
        val flinkConfiguration = restClusterClient.flinkConfiguration
        val clusterSpecification = ClusterSpecification.fromConfiguration(flinkConfiguration)
        return clusterSpecification.numberTaskManagers
    }

    override fun getJobManagerMemoryMB(): Int {
        val flinkConfiguration = restClusterClient.flinkConfiguration
        val clusterSpecification = ClusterSpecification.fromConfiguration(flinkConfiguration)
        /*val jobManagerMemory = flinkConfiguration.getString(JobManagerOptions.JOB_MANAGER_HEAP_MEMORY)
        val jobManagerMemorySize = jobManagerMemory.removeSuffix("m")*/
        return clusterSpecification.masterMemoryMB
    }

    override fun getTaskManagerMemoryMB(): Int {
        val flinkConfiguration = restClusterClient.flinkConfiguration
        val clusterSpecification = ClusterSpecification.fromConfiguration(flinkConfiguration)
        return clusterSpecification.taskManagerMemoryMB
    }

    override fun getSlotsPerTaskManager(): Int {
        val flinkConfiguration = restClusterClient.flinkConfiguration
        val clusterSpecification = ClusterSpecification.fromConfiguration(flinkConfiguration)
        return clusterSpecification.slotsPerTaskManager
    }

    override fun getQueue(): String {
        return ""
    }

    override fun getAppName(): String {
        return ""
    }

    override fun killCluster() {
    }

    /**
     * 关闭flink cluster rest客户端
     */
    override fun close() {
        this.shutdown()
    }
}
