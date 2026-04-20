/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.rule

import org.apache.flink.types.Row

/**
 * 规则算子接口
 *
 * Created by YouWei Zhang on 2020/4/5.
 */
interface RuleFunctor {
    /**
     * 规则算子逻辑
     *
     * @param row 流数据
     */
    operator fun invoke(row: Row): Boolean
}
