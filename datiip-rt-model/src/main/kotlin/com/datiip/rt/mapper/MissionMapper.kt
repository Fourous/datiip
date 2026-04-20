/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.mapper

import com.datiip.rt.entity.MissionEntity
import org.apache.ibatis.annotations.Mapper

/**
 * tb_mission_info数据库操作
 *
 * created by Xiao Zeng on 2020/5/8
 */
@Mapper
interface MissionMapper {

    /**
     * 新增一条任务信息
     *
     * @param missionEntity 任务信息
     */
    fun insert(missionEntity: MissionEntity)

    /**
     * 新增或者更新一条任务信息
     *
     * @param missionEntity 任务信息
     */
    fun insertOrUpdate(missionEntity: MissionEntity)

    /**
     * 查询任务信息
     *
     * @param missionID 任务id
     */
    fun get(missionID: String): MissionEntity

    /**
     * 删除一条任务信息
     *
     * @param missionID 任务id
     */
    fun delete(missionID: String)

    /**
     * 更新任务信息
     *
     * @param missionEntity 任务信息
     */
    fun update(missionEntity: MissionEntity)

    /**
     * 根据模型id与任务状态获取任务列表
     *
     * @param missionEntity 任务信息
     */
    fun getMissionsByModelIDWithStatus(missionEntity: MissionEntity): List<MissionEntity>

    /**
     * 获取模型关联的任务总数
     *
     * @param modelID 模型id
     */
    fun getMissionCountByModelID(modelID: String): Int

    /**
     * 获取模型关联的任务列表
     *
     * @param modelID 模型id
     */
    fun getMissionsByModelID(modelID: String): List<MissionEntity>

    /**
     * 获取每个模型对应的任务总数
     */
    fun getAllMissionCount(): List<Map<String, Int>>
}
