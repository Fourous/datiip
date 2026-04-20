package com.datiip.rt.core

import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.core.entrypoint.YarnClusterDescriptor
import com.datiip.rt.vo.request.PerJobParamVo
import org.apache.flink.api.common.JobID
import org.apache.flink.api.common.JobSubmissionResult
import org.apache.flink.client.program.ClusterClient
import org.apache.flink.configuration.CoreOptions
import org.apache.flink.configuration.GlobalConfiguration
import org.apache.flink.configuration.JobManagerOptions
import org.apache.flink.runtime.jobgraph.JobGraph
import org.apache.flink.runtime.jobgraph.JobStatus
import org.apache.flink.yarn.cli.FlinkYarnSessionCli
import org.apache.hadoop.fs.Path
import org.apache.hadoop.security.UserGroupInformation
import org.apache.hadoop.yarn.api.records.ApplicationId
import org.apache.hadoop.yarn.client.api.YarnClient
import org.apache.hadoop.yarn.conf.YarnConfiguration
import org.slf4j.LoggerFactory
import java.io.File

/**
 * created by YuKang Hu on 2021/6/1
 *
 * flink on yarn客户端
 */
class PerJobClusterJobMgr(yarnSessionParams: PerJobParamVo) : JobMgr {

    private val logger = LoggerFactory.getLogger(PerJobClusterJobMgr::class.java)

    companion object {
        /**
         * yarn配置
         */
        private val yarnConfig = YarnConfiguration().apply {
            addResource(Path(ApplicationConfig.flinkConfPath + File.separator + "core-site.xml"))
            addResource(Path(ApplicationConfig.flinkConfPath + File.separator + "hdfs-site.xml"))
            addResource(Path(ApplicationConfig.flinkConfPath + File.separator + "yarn-site.xml"))
            this.set("fs.hdfs.impl.disable.cache", "true")
            this.set("fs.hdfs.impl", org.apache.hadoop.hdfs.DistributedFileSystem::class.java.name)
        }

        /**
         * flink-conf.yaml
         *
         */
        private val flinkConf = GlobalConfiguration.loadConfiguration(ApplicationConfig.flinkConfPath).apply {
            this.setString(CoreOptions.FLINK_HADOOP_CONF_DIR, ApplicationConfig.flinkConfPath)
            this.setString(CoreOptions.FLINK_YARN_CONF_DIR, ApplicationConfig.flinkConfPath)
            this.setString("fs.hdfs.hadoopconf", ApplicationConfig.flinkConfPath)
        }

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

    private val containerNum: Int
    private val jm: Int
    private val tm: Int
    private val slot: Int

    init {
        securityMgr.login()
        yarnClient = YarnClient.createYarnClient()
        yarnClient.init(yarnConfig)
        yarnClient.start()

        containerNum = yarnSessionParams.containerNum!!
        jm = yarnSessionParams.jm!!
        tm = yarnSessionParams.tm!!
        slot = yarnSessionParams.slot!!

        val path = Path(ApplicationConfig.flinkProvidedUserJarFiles + File.separator + "flink-dist_2.11-1.7.2.jar")
        val providedUserJars = File(ApplicationConfig.flinkProvidedUserJarFiles).listFiles()!!.filter {
            it.isDirectory
        }.map {
            it
        }.toList()
        val args: ArrayList<String> = arrayListOf()
        args.add("-j")
        args.add(path.toString())
        args.add("-n")
        args.add("${yarnSessionParams.containerNum}")
        args.add("-jm")
        args.add("${yarnSessionParams.jm}m")
        args.add("-tm")
        args.add("${yarnSessionParams.tm}m")
        args.add("-s")
        args.add("${yarnSessionParams.slot}")
        args.add("-nm")
        args.add(yarnSessionParams.appName!!)
        args.add("-qu")
        args.add(yarnSessionParams.queue!!)
        args.add("-d")
        logger.info("======LoginUser:${UserGroupInformation.getLoginUser()}=======CurrentUser:${UserGroupInformation.getCurrentUser()}=======")
        yarnClusterDescriptor = YarnClusterDescriptor(
            flinkConf, yarnConfig, ApplicationConfig.flinkConfPath, yarnClient, true)
        yarnClusterDescriptor.setLocalJarPath(path)
        yarnClusterDescriptor.isDetachedMode = true
        yarnClusterDescriptor.setName(yarnSessionParams.appName)
        yarnClusterDescriptor.setQueue(yarnSessionParams.queue)
        yarnClusterDescriptor.addShipFiles(providedUserJars)
        val yarnSessionCli = FlinkYarnSessionCli(flinkConf, ApplicationConfig.flinkConfPath, "", "")
        val commandLine = yarnSessionCli.parseCommandLineOptions(args.toTypedArray(), true)
        val clusterSpecification = yarnSessionCli.getClusterSpecification(commandLine)
        clusterClient = yarnClusterDescriptor.deploySessionCluster(clusterSpecification)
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

    override fun getNumberTaskManagers(): Int {
        return containerNum
    }

    override fun getJobManagerMemoryMB(): Int {
        return jm
    }

    override fun getTaskManagerMemoryMB(): Int {
        return tm
    }

    override fun getSlotsPerTaskManager(): Int {
        return slot
    }

    override fun getQueue(): String {
        val applicationReport = yarnClient.getApplicationReport(clusterClient.clusterId)
        return applicationReport.queue
    }

    override fun getAppName(): String {
        val applicationReport = yarnClient.getApplicationReport(clusterClient.clusterId)
        return applicationReport.name
    }

    override fun killCluster() {
    }

    /**
     * 关闭flink客户端
     */
    override fun close() {
        this.shutdown()
    }
}
