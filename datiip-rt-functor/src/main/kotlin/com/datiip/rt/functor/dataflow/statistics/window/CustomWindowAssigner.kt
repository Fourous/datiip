package com.datiip.rt.functor.dataflow.statistics.window

import org.apache.flink.annotation.PublicEvolving
import org.apache.flink.api.common.ExecutionConfig
import org.apache.flink.api.common.typeutils.TypeSerializer
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
import org.apache.flink.streaming.api.windowing.assigners.WindowAssigner
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.triggers.Trigger
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import java.util.*

/**
 * @ClassName CustomWindowAssigner
 * @Description
 * @Author huyukang
 * @Date 2021/9/15  10:11
 **/
@PublicEvolving
open class CustomWindowAssigner private constructor(private val size: Long, private val offset: Long) : WindowAssigner<Any, TimeWindow>() {
    //val logger = LoggerFactory.getLogger(CustomWindowAssigner::class.java)

    companion object {
        private const val serialVersionUID = 1L
        var count = 0
        var start = 0L
        var end = 0L

        fun of(size: Time): CustomWindowAssigner {
            return CustomWindowAssigner(size.toMilliseconds(), 0L)
        }

        fun of(size: Time, offset: Time): CustomWindowAssigner {
            return CustomWindowAssigner(size.toMilliseconds(), offset.toMilliseconds())
        }
    }

    override fun getWindowSerializer(p0: ExecutionConfig): TypeSerializer<TimeWindow> {
        return TimeWindow.Serializer()
    }

    override fun getDefaultTrigger(streamExecutionEnvironmen: StreamExecutionEnvironment): Trigger<Any, TimeWindow> {
        return CustomEventTimeTrigger.create()
    }

    override fun isEventTime(): Boolean {
        return true
    }

    override fun assignWindows(element: Any, timestamp: Long, windowAssignerContext: WindowAssignerContext): Collection<TimeWindow> {
        /*logger.info("=====timestamp:$timestamp===")
        logger.info("=====count:$count===")
        logger.info("=====start:$start===")
        logger.info("=====end:$end===")*/
        if (timestamp > Long.MIN_VALUE) {
            if (count == 0) {
                count += 1
                start = timestamp
                end = start + this.size
                return Collections.singletonList(TimeWindow(start, end))
            } else {
                if (timestamp in start until end) {
                    return Collections.singletonList(TimeWindow(start, end))
                }
                return if (timestamp >= end) {
                    start = timestamp
                    end = start + this.size
                    Collections.singletonList(TimeWindow(start, end))
                } else {
                    Collections.singletonList(TimeWindow(start, end))
                }
            }
            /*val start = TimeWindow.getWindowStartWithOffset(timestamp, offset, size)
            val end = start + this.size
            logger.info("=====start:$start===")
            logger.info("=====end:$end===")
            return Collections.singletonList(TimeWindow(start, end))*/
        } else {
            throw RuntimeException("Record has Long.MIN_VALUE timestamp (= no timestamp marker). Is the time characteristic set to 'ProcessingTime', or did you forget to call 'DataStream.assignTimestampsAndWatermarks(...)'?")
        }
    }


}
