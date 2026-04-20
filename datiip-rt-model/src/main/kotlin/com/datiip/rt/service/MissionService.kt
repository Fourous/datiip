/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.service

/**
 * 模型任务服务
 *
 * Created by lengwh on 2020-4-17.
 */
interface MissionService {

    /**
     * 提交任务
     *
     * @param missionJson 任务信息
     */
    fun submitMission(missionJson: String): Any

    /**
     * 撤销任务
     *
     * @param missionID 任务id
     */
    fun deleteMission(missionID: String): Any

    /**
     * 查询任务详情
     *
     * @param missionID 任务id
     */
    fun getMissionDetail(missionID: String): Any

    /**
     * 查询任务状态
     *
     * @param missionID 任务id
     */
    fun getMissionStatus(missionID: String): Any

    /**
     * 查询模型的所有任务
     *
     * @param modelID 模型id
     */
    fun getMissionCountByModelID(modelID: String): Int

    /**
     * 查询所有模型的任务数量
     */
    fun getAllMissionCount(): Map<String, Int>
}
