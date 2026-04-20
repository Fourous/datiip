/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.datafactory

import com.datiip.rt.functor.datafactory.entity.Resource
import com.datiip.rt.metadata.model.Datalake

/**
 * 数据工厂服务接口
 *
 * created by ZhiHui Liu on 2020/5/18
 */
interface DataFactoryService {

    /**
     * 同时查询多个资源id对应的资源信息
     *
     * @param resourceIDs 资源id列表。根据资源id查询对应的资源信息
     */
    fun getResources(resourceIDs: List<String>): List<Resource>

    /**
     * 查询资源信息
     *
     * @param resourceID 资源id
     */
    fun getResource(resourceID: String): Resource

    /**
     * 查询数据库配置信息
     *
     * @param datalakeID 数据库资源id
     */
    fun getDatalake(datalakeID: String): Datalake
}
