package com.datiip.rt.core.entrypoint

import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.core.KerberosMgr
import com.datiip.rt.core.SecurityMgr
import com.datiip.rt.core.UnSecureMgr
import com.datiip.rt.dao.YarnSessionDao
import org.apache.hadoop.fs.Path
import org.apache.hadoop.yarn.client.api.YarnClient
import org.apache.hadoop.yarn.conf.YarnConfiguration
import org.slf4j.LoggerFactory
import java.io.File

/**
 * @ClassName KillApplicationNotExistDB
 * @Description
 * @Author huyukang
 * @Date 2021/7/1  9:49
 **/

class KillApplicationNotExistDB : Runnable {

    private val logger = LoggerFactory.getLogger(KillApplicationNotExistDB::class.java)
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

    init {
        // 身份认证
        securityMgr.login()
        // 创建yarn客户端
        yarnClient = YarnClient.createYarnClient()
        // 初始化yarn集群信息
        yarnClient.init(yarnConfig)
        // 初始化yarn客户端
        yarnClient.start()
    }

    override fun run() {
        val dbApplications = YarnSessionDao.getAll()
        val yarnApplications = yarnClient.applications
        val dbAppIds = dbApplications.map {
            it.applicationId
        }
        val yarnAppIds = yarnApplications.filter {
            dbApplications.map { it1 -> it1.queue }.contains(it.queue)
                && dbApplications.map { it2 -> it2.createUser }.contains(it.user)
        }.map {
            it.applicationId.toString()
        }

        val yarnAppsHaveNotDBApps = yarnAppIds.filter { !dbAppIds.contains(it) }
        yarnAppsHaveNotDBApps.forEach {
            logger.info("==========schedule kill applicationId:$it===========")
            yarnClient.killApplication(ClusterUtil.getApplicationIdFromString(it))
        }
    }
}
