package com.datiip.rt.core.entrypoint

import com.datiip.rt.core.entrypoint.Utils.Companion.setupLocalResource
import com.datiip.rt.core.entrypoint.Utils.Companion.setupYarnClassPath
import org.apache.flink.client.deployment.ClusterDeploymentException
import org.apache.flink.client.deployment.ClusterDescriptor
import org.apache.flink.client.deployment.ClusterRetrieveException
import org.apache.flink.client.deployment.ClusterSpecification
import org.apache.flink.client.deployment.ClusterSpecification.ClusterSpecificationBuilder
import org.apache.flink.client.program.ClusterClient
import org.apache.flink.configuration.Configuration
import org.apache.flink.configuration.CoreOptions
import org.apache.flink.configuration.HighAvailabilityOptions
import org.apache.flink.configuration.IllegalConfigurationException
import org.apache.flink.configuration.JobManagerOptions
import org.apache.flink.configuration.RestOptions
import org.apache.flink.configuration.SecurityOptions
import org.apache.flink.configuration.TaskManagerOptions
import org.apache.flink.runtime.akka.AkkaUtils
import org.apache.flink.runtime.clusterframework.BootstrapTools
import org.apache.flink.runtime.clusterframework.ContaineredTaskManagerParameters
import org.apache.flink.runtime.entrypoint.ClusterEntrypoint
import org.apache.flink.runtime.jobgraph.JobGraph
import org.apache.flink.runtime.jobmanager.HighAvailabilityMode
import org.apache.flink.runtime.taskexecutor.TaskManagerServices
import org.apache.flink.util.FlinkException
import org.apache.flink.util.Preconditions
import org.apache.flink.util.ShutdownHookUtil
import org.apache.flink.yarn.cli.FlinkYarnSessionCli
import org.apache.flink.yarn.configuration.YarnConfigOptions
import org.apache.flink.yarn.configuration.YarnConfigOptions.UserJarInclusion
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.permission.FsAction
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.security.UserGroupInformation
import org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod
import org.apache.hadoop.yarn.api.ApplicationConstants
import org.apache.hadoop.yarn.api.records.ApplicationId
import org.apache.hadoop.yarn.api.records.ApplicationReport
import org.apache.hadoop.yarn.api.records.ApplicationSubmissionContext
import org.apache.hadoop.yarn.api.records.ContainerLaunchContext
import org.apache.hadoop.yarn.api.records.FinalApplicationStatus
import org.apache.hadoop.yarn.api.records.LocalResource
import org.apache.hadoop.yarn.api.records.NodeReport
import org.apache.hadoop.yarn.api.records.NodeState
import org.apache.hadoop.yarn.api.records.QueueInfo
import org.apache.hadoop.yarn.api.records.Resource
import org.apache.hadoop.yarn.api.records.YarnApplicationState
import org.apache.hadoop.yarn.client.api.YarnClient
import org.apache.hadoop.yarn.client.api.YarnClientApplication
import org.apache.hadoop.yarn.conf.YarnConfiguration
import org.apache.hadoop.yarn.exceptions.YarnException
import org.apache.hadoop.yarn.util.Records
import org.slf4j.LoggerFactory
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.io.ObjectOutputStream
import java.io.PrintStream
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Method
import java.net.URISyntaxException
import java.net.URL
import java.nio.file.FileVisitResult
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.SimpleFileVisitor
import java.nio.file.attribute.BasicFileAttributes
import java.util.*

/**
 * @ClassName AbstractYarnClusterDescriptor
 * @Description
 * @Author huyukang
 * @Date 2021/6/11  18:23
 **/
//
// Source code recreated from a .class file by IntelliJ IDEA
// (powered by Fernflower decompiler)
//
abstract class AbstractYarnClusterDescriptor(flinkConfiguration: Configuration, yarnConfiguration: YarnConfiguration, configurationDirectory: String, yarnClient: YarnClient, sharedYarnClient: Boolean) : ClusterDescriptor<ApplicationId> {
    private val LOG = LoggerFactory.getLogger(AbstractYarnClusterDescriptor::class.java)
    private var yarnConfiguration: YarnConfiguration? = null
    var yarnClient: YarnClient? = null
    private var sharedYarnClient: Boolean? = sharedYarnClient
    private var yarnQueue: String? = null
    private var configurationDirectory: String? = null
    private lateinit var flinkJarPath: org.apache.hadoop.fs.Path
    var dynamicPropertiesEncoded: String? = null
    protected var shipFiles: MutableList<File> = LinkedList()
    var flinkConfiguration: Configuration? = null
    @get:Deprecated("")
    @set:Deprecated("")
    var isDetachedMode = false
    private var customName: String? = null
    var zookeeperNamespace: String? = null
    var nodeLabel: String? = null
    private val userJarFiles: MutableSet<File?> = HashSet()
    private var userJarInclusion: UserJarInclusion? = null

    protected abstract val yarnSessionClusterEntrypoint: String?
    protected abstract val yarnJobClusterEntrypoint: String?

    init {
        this.yarnConfiguration = (Preconditions.checkNotNull(yarnConfiguration) as YarnConfiguration)
        if (System.getenv("IN_TESTS") != null) {
            try {
                yarnConfiguration.addResource(File(System.getenv("YARN_CONF_DIR"), "yarn-site.xml").toURI().toURL())
            } catch (var7: Throwable) {
                throw RuntimeException("Error", var7)
            }
        }
        this.yarnClient = (Preconditions.checkNotNull(yarnClient) as YarnClient)
        this.flinkConfiguration = Preconditions.checkNotNull(flinkConfiguration) as Configuration
        this.userJarInclusion = getUserJarInclusionMode(flinkConfiguration)
        this.configurationDirectory = Preconditions.checkNotNull(configurationDirectory) as String
    }


    fun setQueue(queue: String?) {
        yarnQueue = queue
    }

    fun setLocalJarPath(localJarPath: org.apache.hadoop.fs.Path) {
        require(localJarPath.toString().endsWith("jar")) { "The passed jar path ('$localJarPath') does not end with the 'jar' extension" }
        flinkJarPath = localJarPath
    }

    fun addShipFiles(shipFiles: List<File>) {
        this.shipFiles.addAll(shipFiles)
    }

    fun hasUserJarFiles(requiredJarFiles: List<URL?>): Boolean {
        return if (userJarInclusion == UserJarInclusion.DISABLED) {
            false
        } else if (userJarFiles.size != requiredJarFiles.size) {
            false
        } else {
            try {
                val var2: Iterator<*> = requiredJarFiles.iterator()
                var jarFile: URL
                do {
                    if (!var2.hasNext()) {
                        return true
                    }
                    jarFile = var2.next() as URL
                } while (userJarFiles.contains(File(jarFile.toURI())))
                false
            } catch (var4: URISyntaxException) {
                false
            }
        }
    }

    fun setProvidedUserJarFiles(userJarFiles: List<URL?>) {
        val var2: Iterator<*> = userJarFiles.iterator()
        while (var2.hasNext()) {
            val jarFile = var2.next() as URL
            try {
                this.userJarFiles.add(File(jarFile.toURI()))
            } catch (var5: URISyntaxException) {
                throw IllegalArgumentException("Couldn't add local user jar: $jarFile Currently only file:/// URLs are supported.")
            }
        }
    }

    @Throws(YarnDeploymentException::class)
    private fun isReadyForDeployment(clusterSpecification: ClusterSpecification) {
        if (clusterSpecification.numberTaskManagers <= 0) {
            throw YarnDeploymentException("Taskmanager count must be positive")
        } else if (flinkJarPath == null) {
            throw YarnDeploymentException("The Flink jar path is null")
        } else if (configurationDirectory == null) {
            throw YarnDeploymentException("Configuration directory not set")
        } else if (flinkConfiguration == null) {
            throw YarnDeploymentException("Flink configuration object has not been set")
        } else {
            val numYarnMaxVcores: Int
            numYarnMaxVcores = try {
                yarnClient!!.getNodeReports(NodeState.RUNNING).stream().mapToInt { report: NodeReport -> report.capability.virtualCores }.max().orElse(0)
            } catch (var4: Exception) {
                throw YarnDeploymentException("Couldn't get cluster description, please check on the YarnConfiguration", var4)
            }
            val configuredVcores = flinkConfiguration!!.getInteger(YarnConfigOptions.VCORES, clusterSpecification.slotsPerTaskManager)
            if (configuredVcores > numYarnMaxVcores) {
                throw IllegalConfigurationException(String.format("The number of requested virtual cores per node %d exceeds the maximum number of virtual cores %d available in the Yarn Cluster. Please note that the number of virtual cores is set to the number of task slots by default unless configured in the Flink config with '%s.'", configuredVcores, numYarnMaxVcores, YarnConfigOptions.VCORES.key()))
            } else {
                if (System.getenv("HADOOP_CONF_DIR") == null && System.getenv("YARN_CONF_DIR") == null) {
                    LOG.warn("Neither the HADOOP_CONF_DIR nor the YARN_CONF_DIR environment variable is set. The Flink YARN Client needs one of these to be set to properly load the Hadoop configuration for accessing YARN.")
                }
            }
        }
    }

    override fun close() {
        if (!sharedYarnClient!!) {
            yarnClient!!.stop()
        }
    }

    @Throws(ClusterRetrieveException::class)
    override fun retrieve(applicationId: ApplicationId): ClusterClient<ApplicationId> {
        return try {
            if (System.getenv("HADOOP_CONF_DIR") == null && System.getenv("YARN_CONF_DIR") == null) {
                LOG.warn("Neither the HADOOP_CONF_DIR nor the YARN_CONF_DIR environment variable is set.The Flink YARN Client needs one of these to be set to properly load the Hadoop configuration for accessing YARN.")
            }
            val appReport = yarnClient!!.getApplicationReport(applicationId)
            if (appReport.finalApplicationStatus != FinalApplicationStatus.UNDEFINED) {
                LOG.error("The application {} doesn't run anymore. It has previously completed with final status: {}", applicationId, appReport.finalApplicationStatus)
                throw RuntimeException("The Yarn application $applicationId doesn't run anymore.")
            } else {
                val host = appReport.host
                val rpcPort = appReport.rpcPort
                LOG.info("Found application JobManager host name '{}' and port '{}' from supplied application id '{}'", host, rpcPort, applicationId)
                flinkConfiguration!!.setString(JobManagerOptions.ADDRESS, host)
                flinkConfiguration!!.setInteger(JobManagerOptions.PORT, rpcPort)
                flinkConfiguration!!.setString(RestOptions.ADDRESS, host)
                flinkConfiguration!!.setInteger(RestOptions.PORT, rpcPort)
                createYarnClusterClient(this, -1, -1, appReport, flinkConfiguration!!, false)
            }
        } catch (var5: Exception) {
            throw ClusterRetrieveException("Couldn't retrieve Yarn cluster", var5)
        }
    }

    @Throws(ClusterDeploymentException::class)
    override fun deploySessionCluster(clusterSpecification: ClusterSpecification): ClusterClient<ApplicationId> {
        return try {
            deployInternal(clusterSpecification, "Flink session cluster", yarnSessionClusterEntrypoint, null as JobGraph?, false)
        } catch (var3: Exception) {
            throw ClusterDeploymentException("Couldn't deploy Yarn session cluster", var3)
        }
    }

    @Throws(FlinkException::class)
    override fun killCluster(applicationId: ApplicationId) {
        try {
            yarnClient!!.killApplication(applicationId)
            Utils.deleteApplicationFiles(Collections.singletonMap("_FLINK_YARN_FILES", getYarnFilesDir(applicationId).toUri().toString()))
        } catch (var3: IOException) {
            throw FlinkException("Could not kill the Yarn Flink cluster with id $applicationId.", var3)
        } catch (var3: YarnException) {
            throw FlinkException("Could not kill the Yarn Flink cluster with id $applicationId.", var3)
        }
    }

    @Throws(FlinkException::class)
    private fun validateClusterSpecification(clusterSpecification: ClusterSpecification) {
        try {
            val taskManagerMemorySize = clusterSpecification.taskManagerMemoryMB.toLong()
            val cutoff = ContaineredTaskManagerParameters.calculateCutoffMB(flinkConfiguration, taskManagerMemorySize)
            TaskManagerServices.calculateHeapSizeMB(taskManagerMemorySize - cutoff, flinkConfiguration)
        } catch (var6: IllegalArgumentException) {
            throw FlinkException("Cannot fulfill the minimum memory requirements with the provided cluster specification. Please increase the memory of the cluster.", var6)
        }
    }

    @Throws(Exception::class)
    protected fun deployInternal(clusterSpecification: ClusterSpecification, applicationName: String?, yarnClusterEntrypoint: String?, jobGraph: JobGraph?, detached: Boolean): ClusterClient<ApplicationId> {
        validateClusterSpecification(clusterSpecification)
        if (UserGroupInformation.isSecurityEnabled()) {
            val useTicketCache = flinkConfiguration!!.getBoolean(SecurityOptions.KERBEROS_LOGIN_USETICKETCACHE)
            val loginUser = UserGroupInformation.getCurrentUser()
            if (loginUser.authenticationMethod == AuthenticationMethod.KERBEROS && useTicketCache && !loginUser.hasKerberosCredentials()) {
                LOG.error("Hadoop security with Kerberos is enabled but the login user does not have Kerberos credentials")
                throw RuntimeException("Hadoop security with Kerberos is enabled but the login user does not have Kerberos credentials")
            }
        }
        isReadyForDeployment(clusterSpecification)
        checkYarnQueues(yarnClient!!)
        val dynProperties = FlinkYarnSessionCli.getDynamicProperties(dynamicPropertiesEncoded)
        val var20: Iterator<*> = dynProperties.entries.iterator()
        while (var20.hasNext()) {
            val dynProperty: java.util.Map.Entry<String, String> = var20.next() as java.util.Map.Entry<String, String>
            flinkConfiguration!!.setString(dynProperty.key as String, dynProperty.value as String)
        }
        val yarnApplication = yarnClient!!.createApplication()
        val appResponse = yarnApplication.newApplicationResponse
        val maxRes = appResponse.maximumResourceCapability
        val freeClusterMem: ClusterResourceDescription
        freeClusterMem = try {
            getCurrentFreeClusterResources(yarnClient!!)
        } catch (var18: IOException) {
            failSessionDuringDeployment(yarnClient!!, yarnApplication)
            throw YarnDeploymentException("Could not retrieve information about free cluster resources.", var18)
        } catch (var18: YarnException) {
            failSessionDuringDeployment(yarnClient!!, yarnApplication)
            throw YarnDeploymentException("Could not retrieve information about free cluster resources.", var18)
        }
        val yarnMinAllocationMB = yarnConfiguration!!.getInt("yarn.scheduler.minimum-allocation-mb", 0)
        val validClusterSpecification: ClusterSpecification
        validClusterSpecification = try {
            validateClusterResources(clusterSpecification, yarnMinAllocationMB, maxRes, freeClusterMem)
        } catch (var17: YarnDeploymentException) {
            failSessionDuringDeployment(yarnClient!!, yarnApplication)
            throw var17
        }
        LOG.info("Cluster specification: {}", validClusterSpecification)
        val executionMode = if (detached) ClusterEntrypoint.ExecutionMode.DETACHED else ClusterEntrypoint.ExecutionMode.NORMAL
        flinkConfiguration!!.setString(ClusterEntrypoint.EXECUTION_MODE, executionMode.toString())
        val report = startAppMaster(flinkConfiguration, applicationName, yarnClusterEntrypoint, jobGraph, yarnClient!!, yarnApplication, validClusterSpecification)
        val host = report.host
        val port = report.rpcPort
        flinkConfiguration!!.setString(JobManagerOptions.ADDRESS, host)
        flinkConfiguration!!.setInteger(JobManagerOptions.PORT, port)
        flinkConfiguration!!.setString(RestOptions.ADDRESS, host)
        flinkConfiguration!!.setInteger(RestOptions.PORT, port)
        return createYarnClusterClient(this, validClusterSpecification.numberTaskManagers, validClusterSpecification.slotsPerTaskManager, report, flinkConfiguration!!, true)
    }

    @Throws(YarnDeploymentException::class)
    protected fun validateClusterResources(clusterSpecification: ClusterSpecification, yarnMinAllocationMB: Int, maximumResourceCapability: Resource, freeClusterResources: ClusterResourceDescription): ClusterSpecification {
        val taskManagerCount = clusterSpecification.numberTaskManagers
        var jobManagerMemoryMb = clusterSpecification.masterMemoryMB
        var taskManagerMemoryMb = clusterSpecification.taskManagerMemoryMB
        if (jobManagerMemoryMb < yarnMinAllocationMB || taskManagerMemoryMb < yarnMinAllocationMB) {
            LOG.warn("The JobManager or TaskManager memory is below the smallest possible YARN Container size. The value of 'yarn.scheduler.minimum-allocation-mb' is '$yarnMinAllocationMB'. Please increase the memory size.YARN will allocate the smaller containers but the scheduler will account for the minimum-allocation-mb, maybe not all instances you requested will start.")
        }
        if (jobManagerMemoryMb < yarnMinAllocationMB) {
            jobManagerMemoryMb = yarnMinAllocationMB
        }
        if (taskManagerMemoryMb < yarnMinAllocationMB) {
            taskManagerMemoryMb = yarnMinAllocationMB
        }
        val note = "Please check the 'yarn.scheduler.maximum-allocation-mb' and the 'yarn.nodemanager.resource.memory-mb' configuration values\n"
        return if (jobManagerMemoryMb > maximumResourceCapability.memory) {
            throw YarnDeploymentException("The cluster does not have the requested resources for the JobManager available!\nMaximum Memory: " + maximumResourceCapability.memory + "MB Requested: " + jobManagerMemoryMb + "MB. " + "Please check the 'yarn.scheduler.maximum-allocation-mb' and the 'yarn.nodemanager.resource.memory-mb' configuration values\n")
        } else if (taskManagerMemoryMb > maximumResourceCapability.memory) {
            throw YarnDeploymentException("The cluster does not have the requested resources for the TaskManagers available!\nMaximum Memory: " + maximumResourceCapability.memory + " Requested: " + taskManagerMemoryMb + "MB. " + "Please check the 'yarn.scheduler.maximum-allocation-mb' and the 'yarn.nodemanager.resource.memory-mb' configuration values\n")
        } else {
            val noteRsc = "\nThe Flink YARN client will try to allocate the YARN session, but maybe not all TaskManagers are connecting from the beginning because the resources are currently not available in the cluster. The allocation might take more time than usual because the Flink YARN client needs to wait until the resources become available."
            val totalMemoryRequired = jobManagerMemoryMb + taskManagerMemoryMb * taskManagerCount
            if (freeClusterResources.totalFreeMemory < totalMemoryRequired) {
                LOG.warn("This YARN session requires " + totalMemoryRequired + "MB of memory in the cluster. There are currently only " + freeClusterResources.totalFreeMemory + "MB available." + "\nThe Flink YARN client will try to allocate the YARN session, but maybe not all TaskManagers are connecting from the beginning because the resources are currently not available in the cluster. The allocation might take more time than usual because the Flink YARN client needs to wait until the resources become available.")
            }
            if (taskManagerMemoryMb > freeClusterResources.containerLimit) {
                LOG.warn("The requested amount of memory for the TaskManagers (" + taskManagerMemoryMb + "MB) is more than the largest possible YARN container: " + freeClusterResources.containerLimit + "\nThe Flink YARN client will try to allocate the YARN session, but maybe not all TaskManagers are connecting from the beginning because the resources are currently not available in the cluster. The allocation might take more time than usual because the Flink YARN client needs to wait until the resources become available.")
            }
            if (jobManagerMemoryMb > freeClusterResources.containerLimit) {
                LOG.warn("The requested amount of memory for the JobManager (" + jobManagerMemoryMb + "MB) is more than the largest possible YARN container: " + freeClusterResources.containerLimit + "\nThe Flink YARN client will try to allocate the YARN session, but maybe not all TaskManagers are connecting from the beginning because the resources are currently not available in the cluster. The allocation might take more time than usual because the Flink YARN client needs to wait until the resources become available.")
            }
            val nmFree = Arrays.copyOf(freeClusterResources.nodeManagersFree, freeClusterResources.nodeManagersFree.size)
            if (!allocateResource(nmFree, jobManagerMemoryMb)) {
                LOG.warn("Unable to find a NodeManager that can fit the JobManager/Application master. The JobManager requires " + jobManagerMemoryMb + "MB. NodeManagers available: " + Arrays.toString(freeClusterResources.nodeManagersFree) + "\nThe Flink YARN client will try to allocate the YARN session, but maybe not all TaskManagers are connecting from the beginning because the resources are currently not available in the cluster. The allocation might take more time than usual because the Flink YARN client needs to wait until the resources become available.")
            }
            for (i in 0 until taskManagerCount) {
                if (!allocateResource(nmFree, taskManagerMemoryMb)) {
                    LOG.warn("There is not enough memory available in the YARN cluster. The TaskManager(s) require " + taskManagerMemoryMb + "MB each. NodeManagers available: " + Arrays.toString(freeClusterResources.nodeManagersFree) + "\nAfter allocating the JobManager (" + jobManagerMemoryMb + "MB) and (" + i + "/" + taskManagerCount + ") TaskManagers, the following NodeManagers are available: " + Arrays.toString(nmFree) + "\nThe Flink YARN client will try to allocate the YARN session, but maybe not all TaskManagers are connecting from the beginning because the resources are currently not available in the cluster. The allocation might take more time than usual because the Flink YARN client needs to wait until the resources become available.")
                }
            }
            ClusterSpecificationBuilder().setMasterMemoryMB(jobManagerMemoryMb).setTaskManagerMemoryMB(taskManagerMemoryMb).setNumberTaskManagers(clusterSpecification.numberTaskManagers).setSlotsPerTaskManager(clusterSpecification.slotsPerTaskManager).createClusterSpecification()
        }
    }

    private fun checkYarnQueues(yarnClient: YarnClient) {
        try {
            val queues = yarnClient.allQueues
            if (queues.size > 0 && yarnQueue != null) {
                var queueFound = false
                val var4: Iterator<*> = queues.iterator()
                while (var4.hasNext()) {
                    val queue = var4.next() as QueueInfo
                    if (queue.queueName == yarnQueue) {
                        queueFound = true
                        break
                    }
                }
                if (!queueFound) {
                    var queueNames = ""
                    var queue: QueueInfo
                    val var9: Iterator<*> = queues.iterator()
                    while (var9.hasNext()) {
                        queue = var9.next() as QueueInfo
                        queueNames = queueNames + queue.queueName + ", "
                    }
                    LOG.warn("The specified queue '" + yarnQueue + "' does not exist. Available queues: " + queueNames)
                }
            } else {
                LOG.debug("The YARN cluster does not have any queues configured")
            }
        } catch (var7: Throwable) {
            LOG.warn("Error while getting queue information from YARN: " + var7.message)
            if (LOG.isDebugEnabled()) {
                LOG.debug("Error details", var7)
            }
        }
    }

    @Throws(Exception::class)
    fun startAppMaster(configuration: Configuration?, applicationName: String?, yarnClusterEntrypoint: String?, jobGraph: JobGraph?, yarnClient: YarnClient, yarnApplication: YarnClientApplication, clusterSpecification: ClusterSpecification): ApplicationReport {
        try {
            org.apache.flink.core.fs.FileSystem.initialize(configuration)
        } catch (var69: IOException) {
            throw IOException("Error while setting the default filesystem scheme from configuration.", var69)
        }
        val fs = FileSystem.get(yarnConfiguration)
        val homeDir = fs.homeDirectory
        if (fs.javaClass.simpleName != "GoogleHadoopFileSystem" && fs.scheme.startsWith("file")) {
            LOG.warn("The file system scheme is '" + fs.scheme + "'. This indicates that the specified Hadoop configuration path is wrong and the system is using the default Hadoop configuration values.The Flink YARN client needs to store its files in a distributed file system")
        }
        val appContext = yarnApplication.applicationSubmissionContext
        val systemShipFiles: MutableSet<File?> = HashSet(shipFiles.size)
        val var12: Iterator<*> = shipFiles.iterator()
        while (var12.hasNext()) {
            val file = var12.next() as File
            systemShipFiles.add(file.absoluteFile)
        }
        val logbackFile = File(configurationDirectory + File.separator + "logback.xml")
        val hasLogback = logbackFile.exists()
        if (hasLogback) {
            systemShipFiles.add(logbackFile)
        }
        val log4jFile = File(configurationDirectory + File.separator + "log4j.properties")
        val hasLog4j = log4jFile.exists()
        if (hasLog4j) {
            systemShipFiles.add(log4jFile)
            if (hasLogback) {
                LOG.warn("The configuration directory ('$configurationDirectory') contains both LOG4J and Logback configuration files. Please delete or rename one of them.")
            }
        }
        addLibFolderToShipFiles(systemShipFiles)
        val appId = appContext.applicationId
        var zkNamespace = zookeeperNamespace
        if (zkNamespace == null || zkNamespace.isEmpty()) {
            zkNamespace = appId.toString()
            zookeeperNamespace = zkNamespace
        }
        configuration!!.setString(HighAvailabilityOptions.HA_CLUSTER_ID, zkNamespace)
        if (HighAvailabilityMode.isHighAvailabilityModeActivated(configuration)) {
            appContext.maxAppAttempts = configuration.getInteger(YarnConfigOptions.APPLICATION_ATTEMPTS.key(), 2)
            activateHighAvailabilitySupport(appContext)
        } else {
            appContext.maxAppAttempts = configuration.getInteger(YarnConfigOptions.APPLICATION_ATTEMPTS.key(), 1)
        }
        if (jobGraph != null) {
            val var18: Iterator<*> = jobGraph.userJars.iterator()
            while (var18.hasNext()) {
                val path = var18.next() as org.apache.flink.core.fs.Path
                userJarFiles.add(File(path.toUri()))
            }
        }
        val localResources: MutableMap<String, LocalResource> = HashMap(2 + systemShipFiles.size + userJarFiles.size)
        val paths: MutableList<org.apache.hadoop.fs.Path?> = ArrayList(2 + systemShipFiles.size + userJarFiles.size)
        val envShipFileList = StringBuilder()
        val systemClassPaths: MutableList<String> = uploadAndRegisterFiles(systemShipFiles, fs, homeDir, appId, paths, localResources, envShipFileList)
        val userClassPaths: MutableList<String>
        userClassPaths = if (userJarInclusion != UserJarInclusion.DISABLED) {
            uploadAndRegisterFiles(userJarFiles, fs, homeDir, appId, paths, localResources, envShipFileList)
        } else {
            mutableListOf()
        }
        if (userJarInclusion == UserJarInclusion.ORDER) {
            systemClassPaths.addAll(userClassPaths)
        }
        systemClassPaths.sort()
        userClassPaths.sort()
        val classPathBuilder = StringBuilder()
        val flinkClassPathSeparator = ApplicationConstants.CLASS_PATH_SEPARATOR
        var var24: Iterator<*>
        var userClassPath: String?
        if (userJarInclusion == UserJarInclusion.FIRST) {
            var24 = userClassPaths.iterator()
            while (var24.hasNext()) {
                userClassPath = var24.next() as String?
                classPathBuilder.append(userClassPath).append(flinkClassPathSeparator)
            }
        }
        var24 = systemClassPaths.iterator()
        while (var24.hasNext()) {
            userClassPath = var24.next()
            classPathBuilder.append(userClassPath).append(flinkClassPathSeparator)
        }
        if (userJarInclusion == UserJarInclusion.LAST) {
            var24 = userClassPaths.iterator()
            while (var24.hasNext()) {
                userClassPath = var24.next() as String?
                classPathBuilder.append(userClassPath).append(flinkClassPathSeparator)
            }
        }
        val remotePathJar: org.apache.hadoop.fs.Path = setupSingleLocalResource("flink.jar", fs, appId, flinkJarPath, localResources, homeDir, "")
        configuration.setInteger(TaskManagerOptions.NUM_TASK_SLOTS, clusterSpecification.slotsPerTaskManager)
        configuration.setString(TaskManagerOptions.TASK_MANAGER_HEAP_MEMORY, clusterSpecification.taskManagerMemoryMB.toString() + "m")
        val tmpConfigurationFile = File.createTempFile("$appId-flink-conf.yaml", null as String?)
        tmpConfigurationFile.deleteOnExit()
        BootstrapTools.writeConfiguration(configuration, tmpConfigurationFile)
        val remotePathConf: org.apache.hadoop.fs.Path = setupSingleLocalResource("flink-conf.yaml", fs, appId, org.apache.hadoop.fs.Path(tmpConfigurationFile.absolutePath), localResources, homeDir, "")
        paths.add(remotePathJar)
        classPathBuilder.append("flink.jar").append(flinkClassPathSeparator)
        paths.add(remotePathConf)
        classPathBuilder.append("flink-conf.yaml").append(flinkClassPathSeparator)
        if (jobGraph != null) {
            try {
                val fp = File.createTempFile(appId.toString(), null as String?)
                fp.deleteOnExit()
                val output = FileOutputStream(fp)
                var var29: Throwable? = null
                try {
                    val obOutput = ObjectOutputStream(output)
                    var var31: Throwable? = null
                    try {
                        obOutput.writeObject(jobGraph)
                    } catch (var68: Throwable) {
                        var31 = var68
                        throw var68
                    } finally {
                        if (obOutput != null) {
                            if (var31 != null) {
                                try {
                                    obOutput.close()
                                } catch (var66: Throwable) {
                                    var31.addSuppressed(var66)
                                }
                            } else {
                                obOutput.close()
                            }
                        }
                    }
                } catch (var71: Throwable) {
                    var29 = var71
                    throw var71
                } finally {
                    if (output != null) {
                        if (var29 != null) {
                            try {
                                output.close()
                            } catch (var65: Throwable) {
                                var29.addSuppressed(var65)
                            }
                        } else {
                            output.close()
                        }
                    }
                }
                val pathFromYarnURL: org.apache.hadoop.fs.Path = setupSingleLocalResource("job.graph", fs, appId, org.apache.hadoop.fs.Path(fp.toURI()), localResources, homeDir, "")
                paths.add(pathFromYarnURL)
                classPathBuilder.append("job.graph").append(flinkClassPathSeparator)
            } catch (var73: Exception) {
                LOG.warn("Add job graph to local resource fail")
                throw var73
            }
        }
        val yarnFilesDir = getYarnFilesDir(appId)
        val permission = FsPermission(FsAction.ALL, FsAction.NONE, FsAction.NONE)
        fs.setPermission(yarnFilesDir, permission)
        var remoteKrb5Path: org.apache.hadoop.fs.Path? = null
        var remoteYarnSiteXmlPath: org.apache.hadoop.fs.Path? = null
        var hasKrb5 = false
        if (System.getenv("IN_TESTS") != null) {
            val krb5Config = System.getProperty("java.security.krb5.conf")
            if (krb5Config != null && krb5Config.length != 0) {
                val krb5 = File(krb5Config)
                LOG.info("Adding KRB5 configuration {} to the AM container local resource bucket", krb5.absolutePath)
                val krb5ConfPath = org.apache.hadoop.fs.Path(krb5.absolutePath)
                remoteKrb5Path = setupSingleLocalResource("krb5.conf", fs, appId, krb5ConfPath, localResources, homeDir, "")
                val f = File(System.getenv("YARN_CONF_DIR"), "yarn-site.xml")
                LOG.info("Adding Yarn configuration {} to the AM container local resource bucket", f.absolutePath)
                val yarnSitePath = org.apache.hadoop.fs.Path(f.absolutePath)
                remoteYarnSiteXmlPath = setupSingleLocalResource("yarn-site.xml", fs, appId, yarnSitePath, localResources, homeDir, "")
                hasKrb5 = true
            }
        }
        var remotePathKeytab: org.apache.hadoop.fs.Path? = null
        val keytab = configuration.getString(SecurityOptions.KERBEROS_LOGIN_KEYTAB)
        if (keytab != null) {
            LOG.info("Adding keytab {} to the AM container local resource bucket", keytab)
            remotePathKeytab = setupSingleLocalResource("krb5.keytab", fs, appId, org.apache.hadoop.fs.Path(keytab), localResources, homeDir, "")
        }
        val amContainer = setupApplicationMasterContainer(yarnClusterEntrypoint, hasLogback, hasLog4j, hasKrb5, clusterSpecification.masterMemoryMB)
        if (UserGroupInformation.isSecurityEnabled()) {
            LOG.info("Adding delegation token to the AM container..")
            Utils.setTokensFor(amContainer, paths, this.yarnConfiguration!!)
        }
        amContainer.localResources = localResources
        fs.close()
        val appMasterEnv: MutableMap<String, String> = HashMap()
        appMasterEnv.putAll(Utils.getEnvironmentVariables("containerized.master.env.", configuration))
        appMasterEnv["_FLINK_CLASSPATH"] = classPathBuilder.toString()
        appMasterEnv["_CLIENT_TM_COUNT"] = clusterSpecification.numberTaskManagers.toString()
        appMasterEnv["_CLIENT_TM_MEMORY"] = clusterSpecification.taskManagerMemoryMB.toString()
        appMasterEnv["_FLINK_JAR_PATH"] = remotePathJar.toString()
        appMasterEnv["_APP_ID"] = appId.toString()
        appMasterEnv["_CLIENT_HOME_DIR"] = homeDir.toString()
        appMasterEnv["_CLIENT_SHIP_FILES"] = envShipFileList.toString()
        appMasterEnv["_SLOTS"] = clusterSpecification.slotsPerTaskManager.toString()
        appMasterEnv["_DETACHED"] = isDetachedMode.toString()
        appMasterEnv["_ZOOKEEPER_NAMESPACE"] = zookeeperNamespace!!
        appMasterEnv["_FLINK_YARN_FILES"] = yarnFilesDir.toUri().toString()
        appMasterEnv["HADOOP_USER_NAME"] = UserGroupInformation.getCurrentUser().userName
        if (remotePathKeytab != null) {
            appMasterEnv["_KEYTAB_PATH"] = remotePathKeytab.toString()
            val principal = configuration.getString(SecurityOptions.KERBEROS_LOGIN_PRINCIPAL)
            appMasterEnv["_KEYTAB_PRINCIPAL"] = principal
        }
        if (remoteYarnSiteXmlPath != null && remoteKrb5Path != null) {
            appMasterEnv["_YARN_SITE_XML_PATH"] = remoteYarnSiteXmlPath.toString()
            appMasterEnv["_KRB5_PATH"] = remoteKrb5Path.toString()
        }
        if (dynamicPropertiesEncoded != null) {
            appMasterEnv["_DYNAMIC_PROPERTIES"] = dynamicPropertiesEncoded!!
        }
        setupYarnClassPath(yarnConfiguration!!, appMasterEnv)
        amContainer.environment = appMasterEnv
        val capability = Records.newRecord(Resource::class.java) as Resource
        capability.memory = clusterSpecification.masterMemoryMB
        capability.virtualCores = 1
        val customApplicationName = if (customName != null) customName else applicationName
        appContext.applicationName = customApplicationName
        appContext.applicationType = "Apache Flink"
        appContext.amContainerSpec = amContainer
        appContext.resource = capability
        if (yarnQueue != null) {
            appContext.queue = yarnQueue
        }
        setApplicationNodeLabel(appContext)
        setApplicationTags(appContext)
        val deploymentFailureHook: Thread = DeploymentFailureHook(yarnClient, yarnApplication, yarnFilesDir)
        Runtime.getRuntime().addShutdownHook(deploymentFailureHook)
        LOG.info("Submitting application master $appId")
        yarnClient.submitApplication(appContext)
        LOG.info("Waiting for the cluster to be allocated")
        val startTime = System.currentTimeMillis()
        var lastAppState = YarnApplicationState.NEW
        while (true) {
            var report: ApplicationReport
            report = try {
                yarnClient.getApplicationReport(appId)
            } catch (var67: IOException) {
                throw YarnDeploymentException("Failed to deploy the cluster.", var67)
            }
            val appState = report.yarnApplicationState
            LOG.debug("Application State: $appState")
            when (appState) {
                YarnApplicationState.FAILED, YarnApplicationState.FINISHED, YarnApplicationState.KILLED -> throw YarnDeploymentException("The YARN application unexpectedly switched to state " + appState + " during deployment. \nDiagnostics from YARN: " + report.diagnostics + "\nIf log aggregation is enabled on your cluster, use this command to further investigate the issue:\nyarn logs -applicationId " + appId)
                YarnApplicationState.RUNNING -> {
                    LOG.info("YARN application has been deployed successfully.")
                    if (isDetachedMode) {
                        LOG.info("The Flink YARN client has been started in detached mode. In order to stop Flink on YARN, use the following command or a YARN web interface to stop it:\nyarn application -kill $appId\nPlease also note that the temporary files of the YARN session in the home directory will not be removed.")
                    }
                    ShutdownHookUtil.removeShutdownHook(deploymentFailureHook, this.javaClass.simpleName, LOG)
                    return report
                }
            }
            if (appState != lastAppState) {
                LOG.info("Deploying cluster, current state $appState")
            }
            if (System.currentTimeMillis() - startTime > 60000L) {
                LOG.info("Deployment took more than 60 seconds. Please check if the requested resources are available in the YARN cluster")
            }
            lastAppState = appState
            Thread.sleep(250L)
        }
    }

    @Throws(IOException::class)
    private fun getYarnFilesDir(appId: ApplicationId): org.apache.hadoop.fs.Path {
        val fileSystem = FileSystem.get(yarnConfiguration)
        val homeDir = fileSystem.homeDirectory
        return org.apache.hadoop.fs.Path(homeDir, ".flink/$appId/")
    }

    private fun failSessionDuringDeployment(yarnClient: YarnClient, yarnApplication: YarnClientApplication) {
        LOG.info("Killing YARN application")
        try {
            yarnClient.killApplication(yarnApplication.newApplicationResponse.applicationId)
        } catch (var4: Exception) {
            LOG.debug("Error while killing YARN application", var4)
        }
        yarnClient.stop()
    }

    @Throws(YarnException::class, IOException::class)
    private fun getCurrentFreeClusterResources(yarnClient: YarnClient): ClusterResourceDescription {
        val nodes = yarnClient.getNodeReports(*arrayOf(NodeState.RUNNING))
        var totalFreeMemory = 0
        var containerLimit = 0
        val nodeManagersFree = IntArray(nodes.size)
        for (i in nodes.indices) {
            val rep = nodes[i] as NodeReport
            val free = rep.capability.memory - if (rep.used != null) rep.used.memory else 0
            nodeManagersFree[i] = free
            totalFreeMemory += free
            if (free > containerLimit) {
                containerLimit = free
            }
        }
        return ClusterResourceDescription(totalFreeMemory, containerLimit, nodeManagersFree)
    }

    override fun getClusterDescription(): String {
        return try {
            val baos = ByteArrayOutputStream()
            val ps = PrintStream(baos)
            val metrics = yarnClient!!.yarnClusterMetrics
            ps.append("NodeManagers in the ClusterClient " + metrics.numNodeManagers)
            val nodes = yarnClient!!.getNodeReports(*arrayOf(NodeState.RUNNING))
            val format = "|%-16s |%-16s %n"
            ps.printf("|Property         |Value          %n")
            ps.println("+---------------------------------------+")
            var totalMemory = 0
            var totalCores = 0
            val var8: Iterator<*> = nodes.iterator()
            while (var8.hasNext()) {
                val rep = var8.next() as NodeReport
                val res = rep.capability
                totalMemory += res.memory
                totalCores += res.virtualCores
                ps.format("|%-16s |%-16s %n", "NodeID", rep.nodeId)
                ps.format("|%-16s |%-16s %n", "Memory", res.memory.toString() + " MB")
                ps.format("|%-16s |%-16s %n", "vCores", res.virtualCores)
                ps.format("|%-16s |%-16s %n", "HealthReport", rep.healthReport)
                ps.format("|%-16s |%-16s %n", "Containers", rep.numContainers)
                ps.println("+---------------------------------------+")
            }
            ps.println("Summary: totalMemory $totalMemory totalCores $totalCores")
            val qInfo = yarnClient!!.allQueues
            val var13: Iterator<*> = qInfo.iterator()
            while (var13.hasNext()) {
                val q = var13.next() as QueueInfo
                ps.println("Queue: " + q.queueName + ", Current Capacity: " + q.currentCapacity + " Max Capacity: " + q.maximumCapacity + " Applications: " + q.applications.size)
            }
            baos.toString()
        } catch (var11: Exception) {
            throw RuntimeException("Couldn't get cluster description", var11)
        }
    }

    fun setName(name: String) {
        requireNotNull(name) { "The passed name is null" }
        customName = name
    }

    @Throws(InvocationTargetException::class, IllegalAccessException::class)
    private fun activateHighAvailabilitySupport(appContext: ApplicationSubmissionContext) {
        val reflector = ApplicationSubmissionContextReflector.instance
        reflector.setKeepContainersAcrossApplicationAttempts(appContext, true)
        reflector.setAttemptFailuresValidityInterval(appContext, AkkaUtils.getTimeout(flinkConfiguration).toMillis())
    }

    @Throws(InvocationTargetException::class, IllegalAccessException::class)
    private fun setApplicationTags(appContext: ApplicationSubmissionContext) {
        val reflector = ApplicationSubmissionContextReflector.instance
        val tagsString = flinkConfiguration!!.getString(YarnConfigOptions.APPLICATION_TAGS)
        val applicationTags: MutableSet<String?> = HashSet()
        val var5 = tagsString.split(",").toTypedArray()
        val var6 = var5.size
        for (var7 in 0 until var6) {
            val tag = var5[var7]
            val trimmedTag = tag.trim { it <= ' ' }
            if (trimmedTag.isNotEmpty()) {
                applicationTags.add(trimmedTag)
            }
        }
        reflector.setApplicationTags(appContext, applicationTags)
    }

    @Throws(InvocationTargetException::class, IllegalAccessException::class)
    private fun setApplicationNodeLabel(appContext: ApplicationSubmissionContext) {
        if (nodeLabel != null) {
            val reflector = ApplicationSubmissionContextReflector.instance
            reflector.setApplicationNodeLabel(appContext, nodeLabel)
        }
    }

    protected fun addLibFolderToShipFiles(effectiveShipFiles: MutableCollection<File?>) {
        val libDir = System.getenv()["FLINK_LIB_DIR"]
        if (libDir != null) {
            val libDirFile = File(libDir)
            if (!libDirFile.isDirectory) {
                throw YarnDeploymentException("The environment variable 'FLINK_LIB_DIR' is set to '$libDir' but the directory doesn't exist.")
            }
            effectiveShipFiles.add(libDirFile)
        } else if (shipFiles.isEmpty()) {
            LOG.warn("Environment variable '{}' not set and ship files have not been provided manually. Not shipping any library files.", "FLINK_LIB_DIR")
        }
    }

    protected fun setupApplicationMasterContainer(yarnClusterEntrypoint: String?, hasLogback: Boolean, hasLog4j: Boolean, hasKrb5: Boolean, jobManagerMemoryMb: Int): ContainerLaunchContext {
        var javaOpts = flinkConfiguration!!.getString(CoreOptions.FLINK_JVM_OPTIONS)
        if (flinkConfiguration!!.getString(CoreOptions.FLINK_JM_JVM_OPTIONS).length > 0) {
            javaOpts = javaOpts + " " + flinkConfiguration!!.getString(CoreOptions.FLINK_JM_JVM_OPTIONS)
        }
        if (hasKrb5) {
            javaOpts = "$javaOpts -Djava.security.krb5.conf=krb5.conf"
        }
        val amContainer = Records.newRecord(ContainerLaunchContext::class.java) as ContainerLaunchContext
        val startCommandValues: MutableMap<String?, String?> = HashMap()
        startCommandValues["java"] = "\$JAVA_HOME/bin/java"
        startCommandValues["jvmmem"] = "-Xmx" + Utils.calculateHeapSize(jobManagerMemoryMb, flinkConfiguration!!) + "m"
        startCommandValues["jvmopts"] = javaOpts
        var logging = ""
        if (hasLogback || hasLog4j) {
            logging = "-Dlog.file=\"<LOG_DIR>/jobmanager.log\""
            if (hasLogback) {
                logging = "$logging -Dlogback.configurationFile=file:logback.xml"
            }
            if (hasLog4j) {
                logging = "$logging -Dlog4j.configuration=file:log4j.properties"
            }
        }
        startCommandValues["logging"] = logging
        startCommandValues["class"] = yarnClusterEntrypoint
        startCommandValues["redirects"] = "1> <LOG_DIR>/jobmanager.out 2> <LOG_DIR>/jobmanager.err"
        startCommandValues["args"] = ""
        val commandTemplate = flinkConfiguration!!.getString("yarn.container-start-command-template", "%java% %jvmmem% %jvmopts% %logging% %class% %args% %redirects%")
        val amCommand = BootstrapTools.getStartCommand(commandTemplate, startCommandValues)
        amContainer.commands = listOf(amCommand)
        LOG.debug("Application Master start command: $amCommand")
        return amContainer
    }

    @Throws(Exception::class)
    protected abstract fun createYarnClusterClient(descriptor: AbstractYarnClusterDescriptor, numberTaskManagers: Int, slotsPerTaskManager: Int, report: ApplicationReport, flinkConfiguration: Configuration, perJobCluster: Boolean): ClusterClient<ApplicationId>

    private inner class DeploymentFailureHook internal constructor(yarnClient: YarnClient, yarnApplication: YarnClientApplication, yarnFilesDir: org.apache.hadoop.fs.Path) : Thread() {
        private val yarnClient: YarnClient
        private val yarnApplication: YarnClientApplication
        private val yarnFilesDir: org.apache.hadoop.fs.Path
        override fun run() {
            LOG.info("Cancelling deployment from Deployment Failure Hook")
            failSessionDuringDeployment(this.yarnClient, yarnApplication)
            LOG.info("Deleting files in {}.", yarnFilesDir)
            try {
                val fs = FileSystem.get(yarnConfiguration)
                if (!fs.delete(yarnFilesDir, true)) {
                    throw IOException("Deleting files in $yarnFilesDir was unsuccessful")
                }
                fs.close()
            } catch (var2: IOException) {
                LOG.error("Failed to delete Flink Jar and configuration files in HDFS", var2)
            }
        }

        init {
            this.yarnClient = Preconditions.checkNotNull(yarnClient) as YarnClient
            this.yarnApplication = Preconditions.checkNotNull(yarnApplication) as YarnClientApplication
            this.yarnFilesDir = Preconditions.checkNotNull(yarnFilesDir) as org.apache.hadoop.fs.Path
        }
    }

    private class YarnDeploymentException : RuntimeException {
        constructor(message: String?) : super(message) {}
        constructor(message: String?, cause: Throwable?) : super(message, cause) {}

        companion object {
            private const val serialVersionUID = -812040641215388943L
        }
    }

    private class ApplicationSubmissionContextReflector private constructor(clazz: Class<ApplicationSubmissionContext>) {
        private val applicationTagsMethod: Method?
        private val attemptFailuresValidityIntervalMethod: Method?
        private val keepContainersMethod: Method?
        private val nodeLabelExpressionMethod: Method?
        @Throws(InvocationTargetException::class, IllegalAccessException::class)
        fun setApplicationTags(appContext: ApplicationSubmissionContext, applicationTags: Set<String?>?) {
            if (applicationTagsMethod != null) {
                LOG.debug("Calling method {} of {}.", applicationTagsMethod.name, appContext.javaClass.canonicalName)
                applicationTagsMethod.invoke(appContext, applicationTags)
            } else {
                LOG.debug("{} does not support method {}. Doing nothing.", appContext.javaClass.canonicalName, "setApplicationTags")
            }
        }

        @Throws(InvocationTargetException::class, IllegalAccessException::class)
        fun setApplicationNodeLabel(appContext: ApplicationSubmissionContext, nodeLabel: String?) {
            if (nodeLabelExpressionMethod != null) {
                LOG.debug("Calling method {} of {}.", nodeLabelExpressionMethod.name, appContext.javaClass.canonicalName)
                nodeLabelExpressionMethod.invoke(appContext, nodeLabel)
            } else {
                LOG.debug("{} does not support method {}. Doing nothing.", appContext.javaClass.canonicalName, "setNodeLabelExpression")
            }
        }

        @Throws(InvocationTargetException::class, IllegalAccessException::class)
        fun setAttemptFailuresValidityInterval(appContext: ApplicationSubmissionContext, validityInterval: Long) {
            if (attemptFailuresValidityIntervalMethod != null) {
                LOG.debug("Calling method {} of {}.", attemptFailuresValidityIntervalMethod.name, appContext.javaClass.canonicalName)
                attemptFailuresValidityIntervalMethod.invoke(appContext, validityInterval)
            } else {
                LOG.debug("{} does not support method {}. Doing nothing.", appContext.javaClass.canonicalName, "setAttemptFailuresValidityInterval")
            }
        }

        @Throws(InvocationTargetException::class, IllegalAccessException::class)
        fun setKeepContainersAcrossApplicationAttempts(appContext: ApplicationSubmissionContext, keepContainers: Boolean) {
            if (keepContainersMethod != null) {
                LOG.debug("Calling method {} of {}.", keepContainersMethod.name, appContext.javaClass.canonicalName)
                keepContainersMethod.invoke(appContext, keepContainers)
            } else {
                LOG.debug("{} does not support method {}. Doing nothing.", appContext.javaClass.canonicalName, "setKeepContainersAcrossApplicationAttempts")
            }
        }

        companion object {
            private val LOG = LoggerFactory.getLogger(ApplicationSubmissionContextReflector::class.java)
            val instance = ApplicationSubmissionContextReflector(ApplicationSubmissionContext::class.java)
            private const val APPLICATION_TAGS_METHOD_NAME = "setApplicationTags"
            private const val ATTEMPT_FAILURES_METHOD_NAME = "setAttemptFailuresValidityInterval"
            private const val KEEP_CONTAINERS_METHOD_NAME = "setKeepContainersAcrossApplicationAttempts"
            private const val NODE_LABEL_EXPRESSION_NAME = "setNodeLabelExpression"
        }

        init {
            var applicationTagsMethod: Method?
            try {
                applicationTagsMethod = clazz.getMethod("setApplicationTags", MutableSet::class.java)
                LOG.debug("{} supports method {}.", clazz.canonicalName, "setApplicationTags")
            } catch (var10: NoSuchMethodException) {
                LOG.debug("{} does not support method {}.", clazz.canonicalName, "setApplicationTags")
                applicationTagsMethod = null
            }
            this.applicationTagsMethod = applicationTagsMethod
            var attemptFailuresValidityIntervalMethod: Method?
            try {
                attemptFailuresValidityIntervalMethod = clazz.getMethod("setAttemptFailuresValidityInterval", java.lang.Long.TYPE)
                LOG.debug("{} supports method {}.", clazz.canonicalName, "setAttemptFailuresValidityInterval")
            } catch (var9: NoSuchMethodException) {
                LOG.debug("{} does not support method {}.", clazz.canonicalName, "setAttemptFailuresValidityInterval")
                attemptFailuresValidityIntervalMethod = null
            }
            this.attemptFailuresValidityIntervalMethod = attemptFailuresValidityIntervalMethod
            var keepContainersMethod: Method?
            try {
                keepContainersMethod = clazz.getMethod("setKeepContainersAcrossApplicationAttempts", java.lang.Boolean.TYPE)
                LOG.debug("{} supports method {}.", clazz.canonicalName, "setKeepContainersAcrossApplicationAttempts")
            } catch (var8: NoSuchMethodException) {
                LOG.debug("{} does not support method {}.", clazz.canonicalName, "setKeepContainersAcrossApplicationAttempts")
                keepContainersMethod = null
            }
            this.keepContainersMethod = keepContainersMethod
            var nodeLabelExpressionMethod: Method?
            try {
                nodeLabelExpressionMethod = clazz.getMethod("setNodeLabelExpression", String::class.java)
                LOG.debug("{} supports method {}.", clazz.canonicalName, "setNodeLabelExpression")
            } catch (var7: NoSuchMethodException) {
                LOG.debug("{} does not support method {}.", clazz.canonicalName, "setNodeLabelExpression")
                nodeLabelExpressionMethod = null
            }
            this.nodeLabelExpressionMethod = nodeLabelExpressionMethod
        }
    }

    protected class ClusterResourceDescription(val totalFreeMemory: Int, val containerLimit: Int, val nodeManagersFree: IntArray)

    companion object {
        //private val LOG = LoggerFactory.getLogger(AbstractYarnClusterDescriptor::class.java)
        private fun allocateResource(nodeManagers: IntArray, toAllocate: Int): Boolean {
            for (i in nodeManagers.indices) {
                if (nodeManagers[i] >= toAllocate) {
                    nodeManagers[i] -= toAllocate
                    return true
                }
            }
            return false
        }

        @Throws(IOException::class, URISyntaxException::class)
        private fun setupSingleLocalResource(key: String, fs: FileSystem, appId: ApplicationId, localSrcPath: org.apache.hadoop.fs.Path, localResources: MutableMap<String, LocalResource>, targetHomeDir: org.apache.hadoop.fs.Path, relativeTargetPath: String): org.apache.hadoop.fs.Path {
            val resource = setupLocalResource(fs, appId.toString(), localSrcPath, targetHomeDir, relativeTargetPath)
            localResources[key] = resource.f1
            return resource.f0 as org.apache.hadoop.fs.Path
        }

        @Throws(IOException::class, URISyntaxException::class)
        fun uploadAndRegisterFiles(shipFiles: Collection<File?>, fs: FileSystem, targetHomeDir: org.apache.hadoop.fs.Path, appId: ApplicationId, remotePaths: MutableList<org.apache.hadoop.fs.Path?>, localResources: MutableMap<String, LocalResource>, envShipFileList: StringBuilder): MutableList<String> {
            val classPaths: MutableList<String> = ArrayList(2 + shipFiles.size)
            val var8: Iterator<*> = shipFiles.iterator()
            while (true) {
                while (var8.hasNext()) {
                    val shipFile = var8.next() as File
                    if (shipFile.isDirectory) {
                        val shipPath = shipFile.toPath()
                        val parentPath = shipPath.parent
                        Files.walkFileTree(shipPath, object : SimpleFileVisitor<Path>() {
                            @Throws(IOException::class)
                            override fun visitFile(file: Path, attrs: BasicFileAttributes): FileVisitResult {
                                val fileName = file.fileName.toString()
                                if (!fileName.startsWith("flink-dist") || !fileName.endsWith("jar")) {
                                    val relativePath = parentPath.relativize(file)
                                    val key = relativePath.toString()
                                    try {
                                        val remotePath: org.apache.hadoop.fs.Path = setupSingleLocalResource(key, fs, appId, org.apache.hadoop.fs.Path(file.toUri()), localResources, targetHomeDir, relativePath.parent.toString())
                                        remotePaths.add(remotePath)
                                        envShipFileList.append(key).append("=").append(remotePath).append(",")
                                        classPaths.add(key)
                                    } catch (var7: URISyntaxException) {
                                        throw IOException(var7)
                                    }
                                }
                                return FileVisitResult.CONTINUE
                            }
                        })
                    } else if (!shipFile.name.startsWith("flink-dist") || !shipFile.name.endsWith("jar")) {
                        val shipLocalPath = org.apache.hadoop.fs.Path(shipFile.toURI())
                        val key = shipFile.name
                        val remotePath: org.apache.hadoop.fs.Path = setupSingleLocalResource(key, fs, appId, shipLocalPath, localResources, targetHomeDir, "")
                        remotePaths.add(remotePath)
                        envShipFileList.append(key).append("=").append(remotePath).append(",")
                        classPaths.add(key)
                    }
                }
                return classPaths
            }
        }

        private fun getUserJarInclusionMode(config: Configuration): UserJarInclusion {
            val logger = LoggerFactory.getLogger(AbstractYarnClusterDescriptor::class.java)
            val configuredUserJarInclusion = config.getString(YarnConfigOptions.CLASSPATH_INCLUDE_USER_JAR)
            return try {
                UserJarInclusion.valueOf(configuredUserJarInclusion.toUpperCase())
            } catch (var3: IllegalArgumentException) {
                logger.warn("Configuration parameter {} was configured with an invalid value {}. Falling back to default ({}).", YarnConfigOptions.CLASSPATH_INCLUDE_USER_JAR.key(), configuredUserJarInclusion, YarnConfigOptions.CLASSPATH_INCLUDE_USER_JAR.defaultValue())
                UserJarInclusion.valueOf((YarnConfigOptions.CLASSPATH_INCLUDE_USER_JAR.defaultValue() as String))
            }
        }
    }
}
