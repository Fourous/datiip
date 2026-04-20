package com.datiip.rt.service

import com.datiip.rt.entity.CmpJob
import com.datiip.rt.entity.FlinkBackpressure
import com.datiip.rt.entity.FlinkCheckpoint
import com.datiip.rt.entity.FlinkExceptions
import com.datiip.rt.entity.FlinkPlan
import com.datiip.rt.entity.FlinkResourcInfo
import com.datiip.rt.entity.LogInfo
import com.datiip.rt.vo.response.Msg

/**
 * created by YuKang Hu on 2021/1/20
 */
interface FlinkMetricsService {
    //根据jobId获取单个job信息
    fun getJobInfoByJobId(modelID: String): Msg<CmpJob>

    //根据jobId获取FI资源算力信息
    fun getResourceInfoByJobId(modelID: String): Msg<FlinkResourcInfo>

    //根据jobId获取作业执行计划
    fun getJobPlanByJobId(modelID: String): Msg<FlinkPlan>

    //根据jobId获取作业检查点信息
    fun getCheckpointByJobId(modelID: String): Msg<FlinkCheckpoint>

    //根据jobId获取作业异常信息
    fun getExceptionsByJobId(modelID: String): Msg<FlinkExceptions?>

    //根据jobId获取作业背压信息
    fun getBackpressureByJobId(modelID: String): Msg<Map<String, FlinkBackpressure>>

    //查询任务日志
    fun getJobLogs(modelID: String, page: Int, pageSize: Int, queryword: String?, level: String, orderby: Int): Msg<LogInfo>

    //查询资源占用信息
    fun getJobResourceTrend(modelID: String, interval: Int, record: Int): Msg<Map<String,List<Long>>?>

    //查询业务指标信息
    fun getJobBusinessTrend(modelID: String, taskId: String, interval: Int, record: Int): Msg<Map<String, Map<String, List<Long>>>?>
}
