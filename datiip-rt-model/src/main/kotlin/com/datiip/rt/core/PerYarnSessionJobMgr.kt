package com.datiip.rt.core

import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.core.entrypoint.ClusterUtil
import com.datiip.rt.core.entrypoint.YarnClusterDescriptor
import com.datiip.rt.dao.YarnSessionDao
import org.apache.flink.api.common.JobID
import org.apache.flink.api.common.JobSubmissionResult
import org.apache.flink.client.deployment.ClusterSpecification
import org.apache.flink.client.program.ClusterClient
import org.apache.flink.configuration.Configuration
import org.apache.flink.configuration.JobManagerOptions
import org.apache.flink.configuration.RestOptions
import org.apache.flink.runtime.jobgraph.JobGraph
import org.apache.flink.runtime.jobgraph.JobStatus
import org.apache.hadoop.fs.Path
import org.apache.hadoop.yarn.api.records.ApplicationId
import org.apache.hadoop.yarn.client.api.YarnClient
import org.apache.hadoop.yarn.conf.YarnConfiguration
import org.slf4j.LoggerFactory
import java.io.File

/**
 * @ClassName PerYarnSessionJobMgr
 * @Description
 * @Author huyukang
 * @Date 2021/6/22  9:08
 **/
class PerYarnSessionJobMgr(modelID: String) : JobMgr {
    private val logger = LoggerFactory.getLogger(PerYarnSessionJobMgr::class.java)

    companion object {
        /**
         * yarn配置
         */
        private val yarnConfig = YarnConfiguration().apply {
            addResource(Path(ApplicationConfig.flinkConfPath + File.separator + "core-site.xml"))
            addResource(Path(ApplicationConfig.flinkConfPath + File.separator + "hdfs-site.xml"))
            addResource(Path(ApplicationConfig.flinkConfPath + File.separator + "yarn-site.xml"))
        }

        /**
         * flink通信地址配置
         */
        private var flinkConfig: Configuration = Configuration()

        /**
         * flink认证管理
         */
        private val securityMgr: SecurityMgr = if (ApplicationConfig.flinkSecurityMod == "kerberos") {
            KerberosMgr()
        } else {
            UnSecureMgr()
        }
    }

    /**
     * yarn客户端
     */
    private val yarnClient: YarnClient

    /**
     * yarn集群信息
     */
    private val yarnClusterDescriptor: YarnClusterDescriptor

    /**
     * yarn集群客户端
     */
    private val clusterClient: ClusterClient<ApplicationId>

    init {
        // 身份认证
        securityMgr.login()
        // 创建yarn客户端
        yarnClient = YarnClient.createYarnClient()
        // 初始化yarn集群信息
        yarnClient.init(yarnConfig)
        // 初始化yarn客户端
        yarnClient.start()
        val yarnSessionEntity = YarnSessionDao.get(modelID)
        flinkConfig.setString(JobManagerOptions.ADDRESS, yarnSessionEntity!!.adress!!)
        flinkConfig.setInteger(JobManagerOptions.PORT, yarnSessionEntity.jmPort!!.toInt())
        flinkConfig.setString(RestOptions.ADDRESS, yarnSessionEntity.adress!!)
        flinkConfig.setInteger(RestOptions.PORT, yarnSessionEntity.restPort!!.toInt())
        // 配置yarn集群信息
        yarnClusterDescriptor = YarnClusterDescriptor(
            flinkConfig, yarnConfig, ApplicationConfig.flinkConfPath, yarnClient, false)

        val applicationId = ClusterUtil.getApplicationIdFromString(yarnSessionEntity.applicationId!!)
        // 关联flink on yarn
        clusterClient = yarnClusterDescriptor.retrieve(applicationId)
        // 设置集群模型为分离模式（非session模型）
        clusterClient.isDetached = true
    }

    override fun submitJob(jobGraph: JobGraph): JobSubmissionResult {
        try {
            // 身份认证
            securityMgr.login()
            // 提交jobGraph
            return clusterClient.submitJob(jobGraph, this::class.java.classLoader)
        } catch (ex: Exception) {
            throw ex
        }
    }


    override fun getJobStatus(jobID: String): JobStatus {
        try {
            // 身份认证
            securityMgr.login()
            // 获取模型状态
            return clusterClient.getJobStatus(JobID.fromHexString(jobID)).get()
        } catch (ex: Exception) {
            throw ex
        }
    }

    override fun cancelJob(jobID: String) {
        try {
            // 身份认证
            securityMgr.login()
            // 停止模型
            clusterClient.cancel(JobID.fromHexString(jobID))
            yarnClusterDescriptor.killCluster(clusterClient.clusterId)
        } catch (ex: Exception) {
            throw ex
        }
    }

    override fun cancelJobWithSavepoint(jobID: String, savepointDir: String) {
        try {
            // 身份认证
            securityMgr.login()
            // 停止模型并保存状态
            clusterClient.cancelWithSavepoint(JobID.fromHexString(jobID), savepointDir)
        } catch (ex: Exception) {
            throw ex
        }
    }

    override fun shutdown() {
        // 关闭flink on yarn客户端
        clusterClient.shutdown()
    }

    override fun getApplicationId(): String {
        return clusterClient.clusterId.toString()
    }

    override fun getAddress(): String {
        val flinkConfiguration = clusterClient.flinkConfiguration
        return flinkConfiguration.getString(JobManagerOptions.ADDRESS)
    }

    override fun getJMPort(): String {
        val connectionInfo = clusterClient.clusterConnectionInfo
        return connectionInfo.port.toString()
    }

    override fun getRestPort(): String {
        val flinkConfiguration = clusterClient.flinkConfiguration
        return flinkConfiguration.getInteger(JobManagerOptions.PORT).toString()
    }

    override fun killCluster() {
        logger.info("========delete yarn-session,delete applicationId:${clusterClient.clusterId.toString()}!========")
        yarnClusterDescriptor.killCluster(clusterClient.clusterId)
    }

    override fun getNumberTaskManagers(): Int {
        val clusterSpecification = ClusterSpecification.fromConfiguration(clusterClient.flinkConfiguration)
        return clusterSpecification.numberTaskManagers
    }

    override fun getJobManagerMemoryMB(): Int {
        val clusterSpecification = ClusterSpecification.fromConfiguration(clusterClient.flinkConfiguration)
        return clusterSpecification.masterMemoryMB
    }

    override fun getTaskManagerMemoryMB(): Int {
        val clusterSpecification = ClusterSpecification.fromConfiguration(clusterClient.flinkConfiguration)
        return clusterSpecification.taskManagerMemoryMB
    }

    override fun getSlotsPerTaskManager(): Int {
        val clusterSpecification = ClusterSpecification.fromConfiguration(clusterClient.flinkConfiguration)
        return clusterSpecification.slotsPerTaskManager
    }

    override fun getQueue(): String {
        val applicationReport = yarnClient.getApplicationReport(clusterClient.clusterId)
        return applicationReport.queue
    }

    override fun getAppName(): String {
        val applicationReport = yarnClient.getApplicationReport(clusterClient.clusterId)
        return applicationReport.name
    }

    /**
     * 关闭flink客户端
     */
    override fun close() {
        this.shutdown()
    }
}
