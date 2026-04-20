package com.datiip.rt.functor.dataflow.statistics

import org.apache.flink.types.Row
import java.util.function.BiConsumer

/**
 * created by Xiao Zeng on 2020/12/22
 */
object StatisticsStrategyFactory {

    fun getStrategy(statisticsStrategyEnum: StatisticsStrategyEnum, statisticRule: StatisticRule): BiConsumer<MutableIterable<Row>, Row> {
        return when(statisticsStrategyEnum) {
            StatisticsStrategyEnum.AVG -> Avg(statisticRule)
            StatisticsStrategyEnum.COUNT -> Count(statisticRule)
            StatisticsStrategyEnum.MAX -> Max(statisticRule)
            StatisticsStrategyEnum.MIN -> Min(statisticRule)
            StatisticsStrategyEnum.RANGE -> Range(statisticRule)
            StatisticsStrategyEnum.SUM -> Sum(statisticRule)
        }
    }
}
