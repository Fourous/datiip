/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All right reserved.
 ******************************************************************************/


package com.datiip.rt.service

import com.datiip.rt.entity.MissionEntity
import com.datiip.rt.vo.request.MiddleModelVo

/**
 * 模型服务
 *
 * created by Xiao Zeng on 2020/4/1
 */
interface ModelService {
    /**
     * 新增一条模型信息
     *
     * @param modelJson 模型信息
     */
    fun register(modelJson: String): Any


    /**
     * 获取模型列表
     */
    fun getAll(): Any

    /**
     * 获取模型信息
     *
     * @param modelID 模型id
     */
    fun get(modelID: String): Any

    /**
     * 启动一个模型
     *
     * @param modelID 模型id
     * @param system 是否是系统模型（分流模型、数据入库与异步通知模型）
     */
    fun start(modelID: String, system: Boolean): Any

    /**
     * 停止一个模型
     *
     * @param modelID 模型id
     */
    fun stop(modelID: String): Any

    /**
     * 删除一个模型
     *
     * @param modelID 模型id
     */
    fun delete(modelID: String): Any

    /**
     * 查询模型的状态
     *
     * @param modelID 模型id
     */
    fun status(modelID: String): Any

    /**
     * 查询模型下所属的missionID
     *
     * @param modelID 模型id
     */
    fun queryMissionsByModelID(modelID: String): List<MissionEntity>?

    /**
     * 如果启动模型失败，则调用此方法取消模型
     *
     * @param modelID 模型id
     */
    fun cancelJobWhileException(modelID: String)

    /**
     * 获取模型的中间输出数据结构
     * 由[MiddleModelVo.targetRunletName]、[MiddleModelVo.targetStreamName]唯一确定一个节点
     *
     * @param middleModelVo 中间结果查询信息
     */
    fun getMiddleResultColumns(middleModelVo: MiddleModelVo): Any

    /**
     * 以调试的方式启动一个模型
     *
     * @param modelID 模型id
     */
    fun debug(modelID: String): Any

    /**
     * 查询redis获取所有runlet的metric统计信息
     *
     * @param modelID 模型id
     */
    fun metricRedis(modelID: String): Any
}


