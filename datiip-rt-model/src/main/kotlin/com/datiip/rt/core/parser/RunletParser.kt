package com.datiip.rt.core.parser

import com.datiip.rt.metadata.model.Runlet
import com.datiip.rt.vo.request.RunletVo

/**
 * runlet计算算子转换器
 *
 * created by Xiao Zeng on 2020/5/19
 */
class RunletParser : Parser<List<RunletVo>, List<Runlet>> {

    /**
     * runlet转换，由于runlet的协议一致，不需要转换
     */
    override fun parse(bean: List<RunletVo>): List<Runlet> {
        // runlet协议一致，不需要做额外的处理
        return bean.map { runlet ->
            Runlet(
                runlet.name,
                runlet.type,
                runlet.parallelism,
                runlet.depends,
                runlet.functors,
                runlet.metricEnable
            )
        }
    }
}
