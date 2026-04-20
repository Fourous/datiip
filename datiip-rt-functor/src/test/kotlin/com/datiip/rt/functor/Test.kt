package com.datiip.rt.functor

import com.alibaba.druid.pool.DruidDataSourceFactory
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.functor.datafactory.DataFactoryServiceImpl
import com.datiip.rt.util.JdbcUtil
import org.redisson.Redisson
import org.redisson.api.RBucket
import org.redisson.client.codec.StringCodec
import org.redisson.config.Config

/**
 * created by Sunbb on 2021/6/10
 */
fun main() {
    val dataFactoryService = DataFactoryServiceImpl()
    val resource = dataFactoryService.getResource("R-440100-1000000080")
    val dataSourceConfig = resource.datalake.properties
    var dataSource = DruidDataSourceFactory.createDataSource(dataSourceConfig)
    var list = dataSource.connection.use {
        val executeQuery = JdbcUtil.executeQuery(it, "select * from tb_test_weibiao where CURAREA <= 1000000")
        executeQuery
    }
    val redisConfig : org.redisson.config.Config = org.redisson.config.Config().apply {
        val useSingleServer = this.useSingleServer()
        useSingleServer.setAddress("redis://12.14.147.205:6379")
        useSingleServer.setTimeout(300000)
    }
    var configJson = redisConfig.toJSON()
    var redission = Redisson.create(Config.fromJSON(configJson))
    var list2: MutableList<List<Map<String, Any>>> = mutableListOf()
    var subnum = 20000

    for (i in 0 .. 49){
        var listtmp : MutableList<Map<String, Any>> = mutableListOf()
        var preindex = subnum * i
        var lastindex = subnum + preindex
        if (i == 49){
            listtmp = list.subList(preindex, list.size) as MutableList<Map<String, Any>>
            list2.add(listtmp)
        }else{
            listtmp = list.subList(preindex, lastindex) as MutableList<Map<String, Any>>
            list2.add(listtmp)
        }
    }
    for (m in list2.indices){
        var list = list2[m].toList()
        redission.getBucket<List<Map<String, Any>>>("R-440100-1000000080_$m").set(list)
    }
    //redission.getBucket<List<Map<String, Any>>>("R-440100-1000000080").set(list)
    //redission.getBucket<List<Map<String, Any>>>("R-440100-1000000080").set(list)
    //val rList = redission.getList<String>(resourceID, StringCodec()).toList()
    //val rList = redission.getBucket<Map<String, Any>>("R-440100-1000000080", StringCodec())
    //var r = redission.buckets.get<List<Map<String, Any>>>()
    //var b = r.get("R-440100-1000000080")
    //var list2 = redission.getBucket<List<Map<String, Any>>>("R-440100-1000000080").get()

    /*var keys = redission.keys.getKeysByPattern("R-440100-1000000080" + "_*")
    for (key in keys){
        var list = redission.getBucket<List<Map<String, Any>>>(key).get()
    }*/
    print("1")

}
