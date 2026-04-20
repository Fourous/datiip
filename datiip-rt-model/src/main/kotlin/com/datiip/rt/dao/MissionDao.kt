/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.dao

import com.datiip.rt.entity.MissionEntity
import com.datiip.rt.mapper.MissionMapper
import com.datiip.rt.mybatis.DataSourceFactory
import com.datiip.rt.vo.response.MissionStatus
import java.text.SimpleDateFormat
import java.util.*

/**
 * tb_mission_info数据库操作
 *
 * Created by lengwh on 2020-4-17.
 */
object MissionDao {

    private val simpleDateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")

    /**
     * 提交一个模型任务
     *
     * @param missionID 任务id
     * @param modelID 模型id
     * @param startTime 开始时间
     * @param endTime 结束时间
     * @param missionJson 提交的任务数据
     */
    fun insert(missionID: String, modelID: String, startTime: String, endTime: String, missionJson: String) {
        DataSourceFactory.openSession().use {
            val missionMapper = it.getMapper(MissionMapper::class.java)
            val missionEntity = MissionEntity(missionID).apply {
                this.id = UUID.randomUUID().toString()
                this.modelID = modelID
                this.startTime = simpleDateFormat.parse(startTime)
                this.endTime = simpleDateFormat.parse(endTime)
                this.missionStatus = MissionStatus.RUNNING.name
                this.createTime = Date()
                this.missionJson = missionJson
            }
            missionMapper.insert(missionEntity)
        }
    }

    /**
     * 提交或更新一个模型任务
     *
     * @param missionID 任务id
     * @param modelID 模型id
     * @param startTime 开始时间
     * @param endTime 结束时间
     * @param missionJson 提交的任务数据
     */
    fun insertOrUpdate(missionID: String, modelID: String, startTime: String, endTime: String, userID: String, missionJson: String) {
        DataSourceFactory.openSession().use {
            val missionMapper = it.getMapper(MissionMapper::class.java)
            val missionEntity = MissionEntity(missionID).apply {
                this.id = UUID.randomUUID().toString()
                this.modelID = modelID
                this.startTime = simpleDateFormat.parse(startTime)
                this.endTime = simpleDateFormat.parse(endTime)
                this.missionStatus = MissionStatus.RUNNING.name
                this.createTime = Date()
                this.missionJson = missionJson
                this.userID = userID
            }
            missionMapper.insertOrUpdate(missionEntity)
        }
    }

    /**
     * 通过任务id查询任务信息
     *
     * @param missionID 任务id
     */
    fun get(missionID: String): MissionEntity? {
        DataSourceFactory.openSession().use {
            val missionMapper = it.getMapper(MissionMapper::class.java)
            return missionMapper.get(missionID)
        }
    }

    /**
     * 通过任务id删除任务
     *
     * @param missionID 任务id
     */
    fun delete(missionID: String) {
        DataSourceFactory.openSession().use {
            val missionMapper = it.getMapper(MissionMapper::class.java)
            missionMapper.delete(missionID)
        }
    }

    /**
     * 更新任务状态
     *
     * @param missionID 任务id
     * @param status 任务状态
     */
    fun update(missionID: String, status: String) {
        DataSourceFactory.openSession().use {
            val missionMapper = it.getMapper(MissionMapper::class.java)
            val missionEntity = MissionEntity(missionID).apply {
                this.missionStatus = status
            }
            missionMapper.update(missionEntity)
        }
    }

    /**
     * 根据模型id和状态获取任务列表
     *
     * @param modelID 模型id
     * @param status 任务状态
     */
    fun getMissionsByModelIDWithStatus(modelID: String, status: String): List<MissionEntity> {
        DataSourceFactory.openSession().use {
            val missionMapper = it.getMapper(MissionMapper::class.java)
            val missionEntity = MissionEntity().apply {
                this.modelID = modelID
                this.missionStatus = status
            }
            return missionMapper.getMissionsByModelIDWithStatus(missionEntity)
        }
    }

    /**
     * 获取模型关联的任务总数
     *
     * @param modelID 模型id
     */
    fun getMissionCountByModelID(modelID: String): Int {
        DataSourceFactory.openSession().use {
            val missionMapper = it.getMapper(MissionMapper::class.java)
            return missionMapper.getMissionCountByModelID(modelID)
        }
    }

    /**
     * 获取模型关联的任务列表
     *
     * @param modelID 模型id
     */
    fun getMissionsByModelID(modelID: String): List<MissionEntity> {
        DataSourceFactory.openSession().use {
            val missionMapper = it.getMapper(MissionMapper::class.java)
            return missionMapper.getMissionsByModelID(modelID)
        }
    }

    @Suppress("CAST_NEVER_SUCCEEDS")
    fun getAllMissionCount(): Map<String, Int> {
        DataSourceFactory.openSession().use {
            val missionMapper = it.getMapper(MissionMapper::class.java)
            return missionMapper.getAllMissionCount().map { entry ->
                entry["MODEL_ID"] as String to (entry["TOTAL"] as Long).toInt()
            }.toMap()
        }
    }
}
