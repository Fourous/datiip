/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.dao

import com.datiip.rt.vo.response.ModelStatus
import com.datiip.rt.entity.ModelEntity
import com.datiip.rt.mapper.ModelMapper
import com.datiip.rt.mybatis.DataSourceFactory
import java.util.Date
import java.util.UUID

/**
 * tb_model_info数据库操作
 */
object ModelDao {

    /**
     * 注册一个模型
     *
     * @param modelID 模型id
     * @param modelName 模型名称
     * @param parallelism 并行度
     * @param modelJson 模型json数据
     */
    fun insert(modelID: String, modelName: String, parallelism: Int, modelJson: String, perParams: String) {
        DataSourceFactory.openSession().use {
            val modelMapper = it.getMapper(ModelMapper::class.java)
            val modelEntity = ModelEntity(modelID).apply {
                this.id = UUID.randomUUID().toString()
                this.modelName = modelName
                this.parallelism = parallelism
                this.modelStatus = ModelStatus.CREATED.name
                this.modelJson = modelJson
                this.createTime = Date()
                this.perParams = perParams
            }
            modelMapper.insert(modelEntity)
        }
    }

    /**
     * 注册或者更新一个模型
     *
     * @param modelID 模型id
     * @param modelName 模型名称
     * @param parallelism 并行度
     * @param modelJson 模型json数据
     */
    fun insertOrUpdate(modelID: String, modelName: String, parallelism: Int, macroJson: String, modelJson: String, perParams: String) {
        DataSourceFactory.openSession().use {
            val modelMapper = it.getMapper(ModelMapper::class.java)
            val modelEntity = ModelEntity(modelID).apply {
                this.id = UUID.randomUUID().toString()
                this.modelName = modelName
                this.parallelism = parallelism
                this.modelStatus = ModelStatus.CREATED.name
                this.modelJson = modelJson
                this.createTime = Date()
                this.macroJson = macroJson
                this.perParams = perParams
            }
            modelMapper.insertOrUpdate(modelEntity)
        }
    }

    /**
     * 查询模型列表
     */
    fun getAll(): List<ModelEntity> {
        DataSourceFactory.openSession().use {
            val modelMapper = it.getMapper(ModelMapper::class.java)
            return modelMapper.getAll()
        }
    }

    /**
     * 更新模型对应的flink job id
     *
     * @param modelID 模型id
     * @param jobID flink job id
     */
    fun updateJobID(modelID: String, jobID: String) {
        DataSourceFactory.openSession().use {
            val modelMapper = it.getMapper(ModelMapper::class.java)
            val modelEntity = ModelEntity(modelID).apply {
                this.jobID = jobID
            }
            modelMapper.update(modelEntity)
        }
    }

    /**
     * 更新模型状态
     *
     * @param modelID 模型id
     * @param status 模型状态
     */
    fun updateStatus(modelID: String, applicationId: String, status: String) {
        DataSourceFactory.openSession().use {
            val modelMapper = it.getMapper(ModelMapper::class.java)
            val modelEntity = ModelEntity(modelID).apply {
                this.applicationId = applicationId
                this.modelStatus = status
            }
            modelMapper.update(modelEntity)
        }
    }

    /**
     * 获取模型信息
     *
     * @param modelID 模型id
     */
    fun get(modelID: String): ModelEntity? {
        DataSourceFactory.openSession().use {
            val modelMapper = it.getMapper(ModelMapper::class.java)
            return modelMapper.get(modelID)
        }
    }

    /**
     * 删除模型
     *
     * @param modelID 模型id
     */
    fun delete(modelID: String) {
        DataSourceFactory.openSession().use {
            val modelMapper = it.getMapper(ModelMapper::class.java)
            return modelMapper.delete(modelID)
        }
    }
}
