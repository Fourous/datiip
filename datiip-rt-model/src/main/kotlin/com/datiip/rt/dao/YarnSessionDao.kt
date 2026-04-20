package com.datiip.rt.dao

import com.datiip.rt.entity.YarnSessionEntity
import com.datiip.rt.mapper.YarnSessionMapper
import com.datiip.rt.mybatis.DataSourceFactory
import org.apache.hadoop.security.UserGroupInformation
import java.util.*

/**
 * tb_yarn_session_info数据库操作
 *
 * created by YuKang Hu on 2021/6/3
 */
object YarnSessionDao {


    /**
     *
     * 插入或更新一条应用信息
     *
     * @param applicationId 应用Id
     * @param modelID 模型Id
     * @param jm jobmanager分配内存大小
     * @param tm taskmanager分配内存大小
     * @param containerNum 容器数量（taskmanager数量）
     * @param slot 每个taskmanager的taskslot数量
     * @param queue 指定yarn队列
     * @param appName 部署到yarn上的自定义应用名称
     * @param address 生成的应用所在ip
     * @param restPort rest端口
     *
     */
    fun insertOrUpdate(modelID: String, applicationId: String, containerNum: Int, jm: Int, tm: Int, slot: Int, queue: String, appName: String, address: String, jmPort: String, restPort: String) {
        DataSourceFactory.openSession().use {
            val yarnSessionMapper = it.getMapper(YarnSessionMapper::class.java)
            val yarnSessionEntity = YarnSessionEntity(modelID).apply {
                this.id = UUID.randomUUID().toString()
                this.applicationId = applicationId
                this.containerNum = containerNum
                this.jm = jm
                this.tm = tm
                this.slot = slot
                this.queue = queue
                this.appName = appName
                this.adress = address
                this.jmPort = jmPort
                this.restPort = restPort
                this.createTime = Date()
                this.createUser = UserGroupInformation.getLoginUser().userName
            }
            yarnSessionMapper.insertOrUpdate(yarnSessionEntity)
        }
    }

    /**
     * 查询所有应用
     */
    fun getAll(): List<YarnSessionEntity> {
        DataSourceFactory.openSession().use {
            val yarnSessionMapper = it.getMapper(YarnSessionMapper::class.java)
            return yarnSessionMapper.getAll()
        }
    }


    /**
     * 获取一条应用信息
     *
     * @param modelID 模型id
     *
     */
    fun get(modelID: String): YarnSessionEntity?{
        DataSourceFactory.openSession().use {
            val yarnSessionMapper = it.getMapper(YarnSessionMapper::class.java)
            return yarnSessionMapper.get(modelID)
        }
    }


    /**
     * 删除一条应用信息
     *
     * @param applicationId 应用id
     * @param modelID 模型id
     */
    fun delete(modelID: String){
        DataSourceFactory.openSession().use {
            val yarnSessionMapper = it.getMapper(YarnSessionMapper::class.java)
            yarnSessionMapper.delete(modelID)
        }
    }


}
