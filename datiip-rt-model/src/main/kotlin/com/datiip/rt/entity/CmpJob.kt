package com.datiip.rt.entity

import java.util.*

/**
 * created by YuKang Hu on 2021/1/19
 */
class CmpJob {
    var jobId: String = ""
    var appId: String = ""
    var appName: String = ""
    var jobName: String = ""
    var jobPath: String = ""
    var jobDes: String? = null
    var typeId: String? = null
    var ftpPath: String? = null
    var createTime: Date? = null
    var updateTime: Date? = null
    var submitTime: Date? = null
    var createUser: String = ""
    var updateUser: String? = null
    var packageId: String = ""
    var finishTime: Date? = null
    var approveState: String = ""
    var jobStatus: String = ""
    var jobCpu: Int? = null
    var jobPartition: Int? = null
    var missionId: String? = null
    var submitStatus: String = ""
    var finalStatus: String? = null
    var databaseId: String = ""
    var jobType: String = ""
    var projectId: String? = null
    var execCount: String? = null
    var execSuccessCount: String? = null
    var typeName: String? = null
    var packageName: String = ""
    var packageType: String = ""
    var fileName: String = ""
    var fiUser: String = ""
    var fiQueue: String = ""
    var tenantCode: String = ""
    var tenantName: String = ""
    var krb5Conf: String? = null
    var userKeytab: String? = null
    var resourceId: String = ""
    var resourceName: String = ""
    var fiClusterName: String = ""
    var jobCmd: String = ""
    var preCmd: String? = null
    var jobParam: String? = null
    var scheduleId: String? = null
    var startTime: Date? = null
    var clientId: String = ""
    var SparkClientInfo: Any? = null
    var endTime: Date? = null
    var timeout = 0
    var execType: String? = null
    var cron: String? = null
    var periodParam: String? = null
    var periodParamDes: String? = null
    var latestSubmitStatus: String? = null
    var latestExecStatus: String? = null
    var latestFinalStatus: String? = null
    var latestExecStartTime: String? = null
    var latestExecDetail: String? = null
    var relateTasks: List<RelateTask>? = null
    var flinkSavePoint: String? = null
}
