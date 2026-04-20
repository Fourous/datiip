package com.datiip.rt.core.entrypoint

import org.apache.flink.api.java.tuple.Tuple2
import org.apache.flink.configuration.Configuration
import org.apache.flink.configuration.ResourceManagerOptions
import org.apache.flink.runtime.clusterframework.BootstrapTools
import org.apache.flink.runtime.clusterframework.ContaineredTaskManagerParameters
import org.apache.flink.runtime.util.HadoopUtils
import org.apache.flink.util.FileUtils
import org.apache.flink.util.StringUtils
import org.apache.flink.yarn.Utils
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.DataOutputBuffer
import org.apache.hadoop.io.Text
import org.apache.hadoop.mapreduce.security.TokenCache
import org.apache.hadoop.security.Credentials
import org.apache.hadoop.security.UserGroupInformation
import org.apache.hadoop.security.token.Token
import org.apache.hadoop.util.StringInterner
import org.apache.hadoop.yarn.api.ApplicationConstants
import org.apache.hadoop.yarn.api.records.ContainerLaunchContext
import org.apache.hadoop.yarn.api.records.LocalResource
import org.apache.hadoop.yarn.api.records.LocalResourceType
import org.apache.hadoop.yarn.api.records.LocalResourceVisibility
import org.apache.hadoop.yarn.conf.YarnConfiguration
import org.apache.hadoop.yarn.util.ConverterUtils
import org.apache.hadoop.yarn.util.Records
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.io.File
import java.io.IOException
import java.lang.reflect.InvocationTargetException
import java.nio.ByteBuffer
import java.util.*

/**
 * @ClassName Utils
 * @Description
 * @Author huyukang
 * @Date 2021/6/16  9:36
 **/
//
// Source code recreated from a .class file by IntelliJ IDEA
// (powered by Fernflower decompiler)
//

class Utils private constructor() {
    companion object {
        private val LOG = LoggerFactory.getLogger(Utils::class.java)
        const val KEYTAB_FILE_NAME = "krb5.keytab"
        const val KRB5_FILE_NAME = "krb5.conf"
        const val YARN_SITE_FILE_NAME = "yarn-site.xml"
        fun calculateHeapSize(memory: Int, conf: Configuration): Int {
            val memoryCutoffRatio = conf.getFloat(ResourceManagerOptions.CONTAINERIZED_HEAP_CUTOFF_RATIO)
            val minCutoff = conf.getInteger(ResourceManagerOptions.CONTAINERIZED_HEAP_CUTOFF_MIN)
            return if (memoryCutoffRatio <= 1.0f && memoryCutoffRatio >= 0.0f) {
                if (minCutoff > memory) {
                    throw IllegalArgumentException("The configuration value '" + ResourceManagerOptions.CONTAINERIZED_HEAP_CUTOFF_MIN.key() + "' is higher (" + minCutoff + ") than the requested amount of memory " + memory)
                } else {
                    var heapLimit = (memory.toFloat() * memoryCutoffRatio).toInt()
                    if (heapLimit < minCutoff) {
                        heapLimit = minCutoff
                    }
                    memory - heapLimit
                }
            } else {
                throw IllegalArgumentException("The configuration value '" + ResourceManagerOptions.CONTAINERIZED_HEAP_CUTOFF_RATIO.key() + "' must be between 0 and 1. Value given=" + memoryCutoffRatio)
            }
        }

        fun setupYarnClassPath(conf: org.apache.hadoop.conf.Configuration, appMasterEnv: MutableMap<String, String>) {
            addToEnvironment(appMasterEnv, ApplicationConstants.Environment.CLASSPATH.name, appMasterEnv["_FLINK_CLASSPATH"]!!)
            val applicationClassPathEntries = conf.getStrings("yarn.application.classpath", *YarnConfiguration.DEFAULT_YARN_APPLICATION_CLASSPATH)
            val var4 = applicationClassPathEntries.size
            for (var5 in 0 until var4) {
                val c = applicationClassPathEntries[var5]
                addToEnvironment(appMasterEnv, ApplicationConstants.Environment.CLASSPATH.name, c.trim { it <= ' ' })
            }
        }

        @Throws(IOException::class)
        fun setupLocalResource(fs: FileSystem, appId: String, localSrcPath: Path, homedir: Path?, relativeTargetPath: String): Tuple2<Path, LocalResource> {
            val localFile = File(localSrcPath.toUri().path)
            return if (localFile.isDirectory) {
                throw IllegalArgumentException("File to copy must not be a directory: $localSrcPath")
            } else {
                val suffix = ".flink/" + appId + (if (relativeTargetPath.isEmpty()) "" else "/$relativeTargetPath") + "/" + localSrcPath.name
                val dst = Path(homedir, suffix)
                LOG.debug("Copying from {} to {}", localSrcPath, dst)
                fs.copyFromLocalFile(false, true, localSrcPath, dst)
                fs.setTimes(dst, localFile.lastModified(), -1L)
                val resource: LocalResource = registerLocalResource(dst, localFile.length(), localFile.lastModified())
                Tuple2.of(dst, resource)
            }
        }

        fun deleteApplicationFiles(env: Map<String?, String?>) {
            val applicationFilesDir = env["_FLINK_YARN_FILES"]
            if (!StringUtils.isNullOrWhitespaceOnly(applicationFilesDir)) {
                val path = org.apache.flink.core.fs.Path(applicationFilesDir)
                try {
                    val fileSystem = path.fileSystem
                    if (!fileSystem.delete(path, true)) {
                        LOG.error("Deleting yarn application files under {} was unsuccessful.", applicationFilesDir)
                    }
                } catch (var4: IOException) {
                    LOG.error("Could not properly delete yarn application files directory {}.", applicationFilesDir, var4)
                }
            } else {
                LOG.debug("No yarn application files directory set. Therefore, cannot clean up the data.")
            }
        }

        private fun registerLocalResource(remoteRsrcPath: Path, resourceSize: Long, resourceModificationTime: Long): LocalResource {
            val localResource = Records.newRecord(LocalResource::class.java) as LocalResource
            localResource.resource = ConverterUtils.getYarnUrlFromURI(remoteRsrcPath.toUri())
            localResource.size = resourceSize
            localResource.timestamp = resourceModificationTime
            localResource.type = LocalResourceType.FILE
            localResource.visibility = LocalResourceVisibility.APPLICATION
            return localResource
        }

        @Throws(IOException::class)
        private fun registerLocalResource(fs: FileSystem, remoteRsrcPath: Path): LocalResource {
            val localResource = Records.newRecord(LocalResource::class.java) as LocalResource
            val jarStat = fs.getFileStatus(remoteRsrcPath)
            localResource.resource = ConverterUtils.getYarnUrlFromURI(remoteRsrcPath.toUri())
            localResource.size = jarStat.len
            localResource.timestamp = jarStat.modificationTime
            localResource.type = LocalResourceType.FILE
            localResource.visibility = LocalResourceVisibility.APPLICATION
            return localResource
        }

        @Throws(IOException::class)
        fun setTokensFor(amContainer: ContainerLaunchContext, paths: List<Path?>, conf: org.apache.hadoop.conf.Configuration) {
            val credentials = Credentials()
            TokenCache.obtainTokensForNamenodes(credentials, paths.toTypedArray(), conf)
            obtainTokenForHBase(credentials, conf)
            val currUsr = UserGroupInformation.getCurrentUser()
            val usrTok = currUsr.tokens
            val var6: Iterator<*> = usrTok.iterator()
            while (var6.hasNext()) {
                val token = var6.next() as Token<*>
                val id = Text(token.identifier)
                LOG.info("Adding user token $id with $token")
                credentials.addToken(id, token)
            }
            val dob = DataOutputBuffer()
            var var19: Throwable? = null
            try {
                credentials.writeTokenStorageToStream(dob)
                if (LOG.isDebugEnabled()) {
                    LOG.debug("Wrote tokens. Credentials buffer length: " + dob.length)
                }
                val securityTokens = ByteBuffer.wrap(dob.data, 0, dob.length)
                amContainer.tokens = securityTokens
            } catch (var16: Throwable) {
                var19 = var16
                throw var16
            } finally {
                if (dob != null) {
                    if (var19 != null) {
                        try {
                            dob.close()
                        } catch (var15: Throwable) {
                            var19.addSuppressed(var15)
                        }
                    } else {
                        dob.close()
                    }
                }
            }
        }

        @Throws(IOException::class)
        private fun obtainTokenForHBase(credentials: Credentials, conf: org.apache.hadoop.conf.Configuration) {
            if (UserGroupInformation.isSecurityEnabled()) {
                LOG.info("Attempting to obtain Kerberos security token for HBase")
                try {
                    Class.forName("org.apache.hadoop.hbase.HBaseConfiguration").getMethod("addHbaseResources", org.apache.hadoop.conf.Configuration::class.java).invoke(null as Any?, conf)
                    LOG.info("HBase security setting: {}", conf["hbase.security.authentication"])
                    if ("kerberos" != conf["hbase.security.authentication"]) {
                        LOG.info("HBase has not been configured to use Kerberos.")
                        return
                    }
                    LOG.info("Obtaining Kerberos security token for HBase")
                    val token = Class.forName("org.apache.hadoop.hbase.security.token.TokenUtil").getMethod("obtainToken", org.apache.hadoop.conf.Configuration::class.java).invoke(null as Any?, conf) as Token<*>
                    if (token == null) {
                        LOG.error("No Kerberos security token for HBase available")
                        return
                    }
                    credentials.addToken(token.service, token)
                    LOG.info("Added HBase Kerberos security token to credentials.")
                } catch (var3: NoSuchMethodException) {
                    LOG.info("HBase is not available (not packaged with this application): {} : \"{}\".", var3.javaClass.simpleName, var3.message)
                } catch (var3: IllegalAccessException) {
                    LOG.info("HBase is not available (not packaged with this application): {} : \"{}\".", var3.javaClass.simpleName, var3.message)
                } catch (var3: InvocationTargetException) {
                    LOG.info("HBase is not available (not packaged with this application): {} : \"{}\".", var3.javaClass.simpleName, var3.message)
                } catch (var3: ClassNotFoundException) {
                    LOG.info("HBase is not available (not packaged with this application): {} : \"{}\".", var3.javaClass.simpleName, var3.message)
                }
            }
        }

        fun addToEnvironment(environment: MutableMap<String, String>, variable: String?, value: String) {
            var `val` = environment[variable]
            `val` = if (`val` == null) {
                value
            } else {
                `val` + ApplicationConstants.CLASS_PATH_SEPARATOR + value
            }
            environment[StringInterner.weakIntern(variable)] = StringInterner.weakIntern(`val`)
        }

        fun getEnvironmentVariables(envPrefix: String, flinkConfiguration: Configuration): Map<String, String> {
            val result: MutableMap<String, String> = HashMap()
            val var3: Iterator<*> = flinkConfiguration.toMap().entries.iterator()
            while (var3.hasNext()) {
                val entry: java.util.Map.Entry<String, String> = var3.next() as java.util.Map.Entry<String, String>
                if ((entry.key as String).startsWith(envPrefix) && (entry.key as String).length > envPrefix.length) {
                    val key = (entry.key as String).substring(envPrefix.length)
                    result[key] = entry.value
                }
            }
            return result
        }

        @Throws(Exception::class)
        fun createTaskExecutorContext(flinkConfig: Configuration?, yarnConfig: YarnConfiguration, env: Map<String?, String?>, tmParams: ContaineredTaskManagerParameters, taskManagerConfig: Configuration?, workingDirectory: String?, taskManagerMainClass: Class<*>?, log: Logger): ContainerLaunchContext {
            val remoteFlinkJarPath = env["_FLINK_JAR_PATH"]
            require(remoteFlinkJarPath != null, "Environment variable %s not set", "_FLINK_JAR_PATH")
            val appId = env["_APP_ID"]
            require(appId != null, "Environment variable %s not set", "_APP_ID")
            val clientHomeDir = env["_CLIENT_HOME_DIR"]
            require(clientHomeDir != null, "Environment variable %s not set", "_CLIENT_HOME_DIR")
            val shipListString = env["_CLIENT_SHIP_FILES"]
            require(shipListString != null, "Environment variable %s not set", "_CLIENT_SHIP_FILES")
            require(env["HADOOP_USER_NAME"] != null, "Environment variable %s not set", "HADOOP_USER_NAME")
            val remoteKeytabPath = env["_KEYTAB_PATH"]
            val remoteKeytabPrincipal = env["_KEYTAB_PRINCIPAL"]
            val remoteYarnConfPath = env["_YARN_SITE_XML_PATH"]
            val remoteKrb5Path = env["_KRB5_PATH"]
            if (log.isDebugEnabled) {
                log.debug("TM:remote keytab path obtained {}", remoteKeytabPath)
                log.debug("TM:remote keytab principal obtained {}", remoteKeytabPrincipal)
                log.debug("TM:remote yarn conf path obtained {}", remoteYarnConfPath)
                log.debug("TM:remote krb5 path obtained {}", remoteKrb5Path)
            }
            val classPathString = env["_FLINK_CLASSPATH"]
            require(classPathString != null, "Environment variable %s not set", "_FLINK_CLASSPATH")
            var keytabResource: LocalResource? = null
            if (remoteKeytabPath != null) {
                log.info("Adding keytab {} to the AM container local resource bucket", remoteKeytabPath)
                val keytabPath = Path(remoteKeytabPath)
                val fs = keytabPath.getFileSystem(yarnConfig)
                keytabResource = registerLocalResource(fs, keytabPath)
            }
            var yarnConfResource: LocalResource? = null
            var krb5ConfResource: LocalResource? = null
            var hasKrb5 = false
            if (remoteYarnConfPath != null && remoteKrb5Path != null) {
                log.info("TM:Adding remoteYarnConfPath {} to the container local resource bucket", remoteYarnConfPath)
                val yarnConfPath = Path(remoteYarnConfPath)
                var fs = yarnConfPath.getFileSystem(yarnConfig)
                yarnConfResource = registerLocalResource(fs, yarnConfPath)
                log.info("TM:Adding remoteKrb5Path {} to the container local resource bucket", remoteKrb5Path)
                val krb5ConfPath = Path(remoteKrb5Path)
                fs = krb5ConfPath.getFileSystem(yarnConfig)
                krb5ConfResource = registerLocalResource(fs, krb5ConfPath)
                hasKrb5 = true
            }
            val remoteJarPath = Path(remoteFlinkJarPath)
            val fs = remoteJarPath.getFileSystem(yarnConfig)
            val flinkJar: LocalResource = registerLocalResource(fs, remoteJarPath)
            val taskManagerConfigFile = File(workingDirectory, UUID.randomUUID().toString() + "-taskmanager-conf.yaml")
            log.debug("Writing TaskManager configuration to {}", taskManagerConfigFile.absolutePath)
            BootstrapTools.writeConfiguration(taskManagerConfig, taskManagerConfigFile)
            val flinkConf: LocalResource
            try {
                val homeDirPath = Path(clientHomeDir)
                val fs1 = homeDirPath.getFileSystem(yarnConfig)
                flinkConf = setupLocalResource(fs1, appId!!, Path(taskManagerConfigFile.toURI()), homeDirPath, "").f1
                log.debug("Prepared local resource for modified yaml: {}", flinkConf)
            } finally {
                try {
                    FileUtils.deleteFileOrDirectory(taskManagerConfigFile)
                } catch (var53: IOException) {
                    log.info("Could not delete temporary configuration file " + taskManagerConfigFile.absolutePath + '.', var53)
                }
            }
            val taskManagerLocalResources: MutableMap<String?, LocalResource?> = HashMap<String?, LocalResource?>()
            taskManagerLocalResources["flink.jar"] = flinkJar
            taskManagerLocalResources["flink-conf.yaml"] = flinkConf
            if (yarnConfResource != null && krb5ConfResource != null) {
                taskManagerLocalResources["yarn-site.xml"] = yarnConfResource
                taskManagerLocalResources["krb5.conf"] = krb5ConfResource
            }
            if (keytabResource != null) {
                taskManagerLocalResources["krb5.keytab"] = keytabResource
            }
            val var67 = shipListString!!.split(",").toTypedArray()
            val var69 = var67.size
            for (var27 in 0 until var69) {
                val pathStr = var67[var27]
                if (!pathStr.isEmpty()) {
                    val keyAndPath = pathStr.split("=").toTypedArray()
                    require(keyAndPath.size == 2, "Invalid entry in ship file list: %s", pathStr)
                    val path = Path(keyAndPath[1])
                    val resource: LocalResource = registerLocalResource(path.getFileSystem(yarnConfig), path)
                    taskManagerLocalResources[keyAndPath[0]] = resource
                }
            }
            log.info("Creating container launch context for TaskManagers")
            val hasLogback = File(workingDirectory, "logback.xml").exists()
            val hasLog4j = File(workingDirectory, "log4j.properties").exists()
            val launchCommand = BootstrapTools.getTaskManagerShellCommand(flinkConfig, tmParams, ".", "<LOG_DIR>", hasLogback, hasLog4j, hasKrb5, taskManagerMainClass)
            if (log.isDebugEnabled) {
                log.debug("Starting TaskManagers with command: $launchCommand")
            } else {
                log.info("Starting TaskManagers")
            }
            val ctx = Records.newRecord(ContainerLaunchContext::class.java) as ContainerLaunchContext
            ctx.commands = listOf(launchCommand)
            ctx.localResources = taskManagerLocalResources
            val containerEnv: MutableMap<String, String> = HashMap()
            containerEnv.putAll(tmParams.taskManagerEnv())
            containerEnv["_FLINK_CLASSPATH"] = classPathString!!
            setupYarnClassPath(yarnConfig, containerEnv)
            containerEnv["HADOOP_USER_NAME"] = UserGroupInformation.getCurrentUser().userName
            if (remoteKeytabPath != null && remoteKeytabPrincipal != null) {
                containerEnv["_KEYTAB_PATH"] = remoteKeytabPath
                containerEnv["_KEYTAB_PRINCIPAL"] = remoteKeytabPrincipal
            }
            ctx.environment = containerEnv
            val fileLocation = System.getenv("HADOOP_TOKEN_FILE_LOCATION")
            if (fileLocation != null) {
                log.debug("Adding security tokens to TaskExecutor's container launch context.")
                try {
                    val dob = DataOutputBuffer()
                    var var32: Throwable? = null
                    try {
                        val readTokenStorageFileMethod = Credentials::class.java.getMethod("readTokenStorageFile", File::class.java, org.apache.hadoop.conf.Configuration::class.java)
                        val cred = readTokenStorageFileMethod.invoke(null as Any?, File(fileLocation), HadoopUtils.getHadoopConfiguration(flinkConfig)) as Credentials
                        cred.writeTokenStorageToStream(dob)
                        val securityTokens = ByteBuffer.wrap(dob.data, 0, dob.length)
                        ctx.tokens = securityTokens
                    } catch (var55: Throwable) {
                        var32 = var55
                        throw var55
                    } finally {
                        if (dob != null) {
                            if (var32 != null) {
                                try {
                                    dob.close()
                                } catch (var54: Throwable) {
                                    var32.addSuppressed(var54)
                                }
                            } else {
                                dob.close()
                            }
                        }
                    }
                } catch (var58: Throwable) {
                    log.error("Failed to add Hadoop's security tokens.", var58)
                }
            } else {
                log.info("Could not set security tokens because Hadoop's token file location is unknown.")
            }
            return ctx
        }

        fun require(condition: Boolean, message: String?, vararg values: Any?) {
            if (!condition) {
                throw RuntimeException(String.format(message!!, *values))
            }
        }
    }

    init {
        throw RuntimeException()
    }
}
