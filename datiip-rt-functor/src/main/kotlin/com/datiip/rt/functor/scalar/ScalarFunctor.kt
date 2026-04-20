/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.scalar

import org.apache.flink.types.Row

/**
 * scalar算子接口
 *
 * Created by YouWei Zhang on 2020/4/5.
 */
interface ScalarFunctor {
    /**
     * scalar算子逻辑
     *
     * @param row 流数据
     */
    operator fun invoke(row: Row)
}
