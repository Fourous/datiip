package com.datiip.rt.core.parser

import com.datiip.rt.core.JobHandler
import com.datiip.rt.metadata.model.Model
import com.datiip.rt.functor.datafactory.DataFactoryServiceImpl
import com.datiip.rt.vo.request.ModelVo
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.slf4j.LoggerFactory

/**
 * 模型转换器
 *
 * created by Xiao Zeng on 2020/5/19
 */
class ModelParser : Parser<ModelVo, Model> {

    var inletParser: InletParser? = null
    var runletParser: RunletParser? = null
    var outletParser: OutletParser? = null
    private val dataFactoryService = DataFactoryServiceImpl()

    /**
     * 将提交的模型json转换成可识别的模型数据
     * @see ModelVo 从外部接收到的模型json
     * @see Model 转换后的模型数据
     */
    override fun parse(bean: ModelVo): Model {
        val logger = LoggerFactory.getLogger(ModelParser::class.java)
        val id = bean.id
        val name = bean.name
        val parallelism = bean.parallelism
        val objectMapper = ObjectMapper().registerKotlinModule()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        val yarnSessionParams = objectMapper.writeValueAsString(bean.perParams)
        val resourceIDs = bean.inlets.map { it.resources[0] }.toList()
        logger.info("modelId=$id resourceIDs=$resourceIDs")
        //通过数据工厂接口获取resource信息
        val resources = dataFactoryService.getResources(resourceIDs)
        logger.info("modelId=$id resources=$resources")
        // 可自定义解析方式，如果未设置解析方式，则使用默认的解析器
        val inlets = (inletParser ?: InletParser(id, resources)).parse(bean.inlets)
        logger.info("modelId=$id inlets=$inlets")
        val runlets = (runletParser ?: RunletParser()).parse(bean.runlets)
        logger.info("modelId=$id runlets=$runlets")
        val outlets = (outletParser ?: OutletParser(id)).parse(bean.outlets)
        logger.info("modelId=$id outlets=$outlets")
        return Model(
            id,
            name,
            parallelism,
            inlets,
            runlets,
            outlets,
            yarnSessionParams
        )
    }
}
