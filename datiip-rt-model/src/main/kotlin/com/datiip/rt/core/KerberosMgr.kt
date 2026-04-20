package com.datiip.rt.core

import com.datiip.rt.common.config.ApplicationConfig
import org.apache.hadoop.security.UserGroupInformation
import java.io.File

/**
 * kerberos认证管理
 *
 * created by Xiao Zeng on 2020/6/29
 */
class KerberosMgr : SecurityMgr {

    /**
     * 用户认证文件
     */
    private val keytab = ApplicationConfig.flinkConfPath + File.separator + "user.keytab"

    /**
     * 是否已经登陆过了，登陆过了则使用上次的认证信息直接登录，否则重新提交认证信息
     */
    private var kerberosRelogin = false

    override fun login() {
        // 用户认证文件存在，且未登录
        if (File(keytab).exists() && !kerberosRelogin) {
            val conf = org.apache.hadoop.conf.Configuration(false)
            // 设置认证方式为kerberos
            conf["hadoop.security.authentication"] = "kerberos"
            // 关联配置文件
            UserGroupInformation.setConfiguration(conf)
            // 上传认证用户、认证文件
            UserGroupInformation.loginUserFromKeytab(ApplicationConfig.flinkPrincipal, keytab)
            // 标识登录状态为已登录
            kerberosRelogin = true
        } else {
            // 已登录状态，使用上次认证信息登录
            UserGroupInformation.getLoginUser().reloginFromKeytab()
        }
    }
}
