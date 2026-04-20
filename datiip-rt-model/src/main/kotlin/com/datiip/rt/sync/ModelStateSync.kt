package com.datiip.rt.sync

import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.env.Container
import com.datiip.rt.core.PerYarnSessionJobMgr
import com.datiip.rt.core.StandaloneJobMgr
import com.datiip.rt.core.YarnSessionJobMgr
import com.datiip.rt.dao.MissionDao
import com.datiip.rt.dao.ModelDao
import com.datiip.rt.dao.YarnSessionDao
import com.datiip.rt.entity.MissionEntity
import com.datiip.rt.service.MissionService
import com.datiip.rt.service.ModelService
import com.datiip.rt.service.impl.MissionServiceImpl
import com.datiip.rt.service.impl.ModelServiceImpl
import com.datiip.rt.vo.response.MissionStatus
import com.datiip.rt.vo.response.ModelState
import com.datiip.rt.vo.response.ModelStatus
import org.slf4j.LoggerFactory

/**
 * 模型状态同步服务
 *
 * created by Xiao Zeng on 2020/8/4
 */
class ModelStateSync : Runnable {
    private val logger = LoggerFactory.getLogger(ModelStateSync::class.java)
    private val modelService: ModelService = ModelServiceImpl()
    private val missionService: MissionService = MissionServiceImpl(modelService)


    override fun run() {
        // 查询所有的模型，分别查询其状态，如果状态不一致，则将同步集群上的任务状态到本地数据库
        for (entity in ModelDao.getAll()) {
            val modelStatus = modelService.status(entity.modelID)
            val sessionEntity = YarnSessionDao.get(entity.modelID)
            // 模型状态查询异常不会进行状态处理，也不会处理关联的mission状态。可能需要根据需求进行调整
            if (modelStatus is ModelState) {
                // 接口查询正常
                if (modelStatus.status.name != entity.modelStatus || entity.applicationId != null) {
                    val newApplicationId = entity.applicationId ?: ""
                    // 模型状态不一致，则更新状态
                    ModelDao.updateStatus(entity.modelID, newApplicationId, modelStatus.status.name)
                    if (modelStatus.status.name != ModelStatus.RUNNING.name && sessionEntity != null) {
                        //先kill,再删记录,防止获取数据库空指针
                        when (ApplicationConfig.flinkDevelopMod) {
                            "yarn-session" -> YarnSessionJobMgr()
                            //根据model获取 address  port  rest.port  applicationId 来停止对应模型，同时删除对应applicationId
                            "per-job" -> PerYarnSessionJobMgr(entity.modelID)
                            else -> StandaloneJobMgr()
                        }.use { jobMgr ->
                            jobMgr.killCluster()
                            jobMgr.shutdown()
                        }
                        ModelDao.updateStatus(entity.modelID, "", ModelStatus.CANCELED.name)
                        //modelStatus为canceled或者failed 删除yarn_session_info表中的该modelID记录
                        logger.info("====ModelStateSync====delete from tb_yarn_session_info where modelID = ${entity.modelID}!========")
                        YarnSessionDao.delete(entity.modelID)
                        Container.JOB_CHANNEL_CONTAINER.remove(entity.modelID)
                    }
                }
                for (mission in modelStatus.missions) {
                    // 遍历任务列表
                    val missionID = mission.missionID
                    // 获取任务状态
                    val missionStatus = missionService.getMissionStatus(missionID)
                    // mission状态查询成功时才会检查状态一致性、更新mission状态，可能需要根据需求进行调整
                    if (missionStatus is MutableMap<*, *>) {
                        val status = missionStatus["status"] as String
                        if (status != mission.status.name) {
                            // 任务状态不一致，则更新状态
                            MissionDao.update(missionID, status)
                        }
                    }
                }
            } else {
                // 模型状态查询异常时,直接将该模型状态更新为取消
                ModelDao.updateStatus(entity.modelID, "", ModelStatus.CANCELED.name)
                if (sessionEntity != null) {
                    //先kill,再删记录,防止获取数据库空指针
                    when (ApplicationConfig.flinkDevelopMod) {
                        "yarn-session" -> YarnSessionJobMgr()
                        //根据model获取 address  port  rest.port  applicationId 来停止对应模型，同时删除对应applicationId
                        "per-job" -> PerYarnSessionJobMgr(entity.modelID)
                        else -> StandaloneJobMgr()
                    }.use { jobMgr ->
                        jobMgr.killCluster()
                        jobMgr.shutdown()
                    }
                    ModelDao.updateStatus(entity.modelID, "", ModelStatus.CANCELED.name)
                    //modelStatus为canceled或者failed 删除yarn_session_info表中的该modelID记录
                    logger.info("====ModelStateSync====delete from tb_yarn_session_info where modelID = ${entity.modelID}!========")
                    YarnSessionDao.delete(entity.modelID)
                    Container.JOB_CHANNEL_CONTAINER.remove(entity.modelID)
                }
                // 获取该模型下所属mission,并将该模型下mission的状态更新为stop
                val missionList = modelService.queryMissionsByModelID(entity.modelID)
                if (missionList is List<MissionEntity> && missionList.isNotEmpty()) {
                    for (mission in missionList) {
                        MissionDao.update(mission.missionID, MissionStatus.STOP.name)
                    }
                }
            }
        }
    }
}
