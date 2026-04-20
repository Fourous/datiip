package com.datiip.rt.functor.dataflow.voice.correlation

import org.apache.flink.annotation.PublicEvolving
import org.apache.flink.api.common.ExecutionConfig
import org.apache.flink.api.common.typeutils.TypeSerializer
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
import org.apache.flink.streaming.api.windowing.assigners.WindowAssigner
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.triggers.Trigger
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.util.*

/**
 * @ClassName VoiceWindowAssigner
 * @Description
 * @Author huyukang
 * @Date 2022/3/8  10:20
 **/

@PublicEvolving
open class VoiceWindowAssigner protected constructor(size: Long, offset: Long, maxOutOfOrderness: Time) : WindowAssigner<Any, TimeWindow>() {
    val logger: Logger = LoggerFactory.getLogger(VoiceWindowAssigner::class.java)
    private var size: Long = 0
    private var offset: Long = 0
    private var maxOutOfOrderness: Long = 0

    //将某个带时间戳timestamp的元素element分配给一个或多个窗口,并返回窗口集合
    override fun assignWindows(element: Any, timestamp: Long, context: WindowAssignerContext): Collection<TimeWindow> {
        //timestamp为实际数据中的事件时间
        return if (timestamp > Long.MIN_VALUE) {
            logger.info("VoiceWindowAssigner====timestamp:$timestamp")
            //事件时间-取模=开始窗口事件(offset为0时),如：199-(199-0+15)%15=195  15为窗口大小
            val start = TimeWindow.getWindowStartWithOffset(timestamp, offset, this.size)
            Collections.singletonList(TimeWindow(start, start + this.size))
        } else {
            throw RuntimeException("Record has Long.MIN_VALUE timestamp (= no timestamp marker). Is the time characteristic set to 'ProcessingTime', or did you forget to call 'DataStream.assignTimestampsAndWatermarks(...)'?")
        }
    }

    //跟windowAssigner关联的默认触发器
    override fun getDefaultTrigger(env: StreamExecutionEnvironment): Trigger<Any, TimeWindow> {
        return VoiceSplitEventTimeTrigger.create(maxOutOfOrderness)
    }

    override fun toString(): String {
        return "VoiceWindowAssigner($size)"
    }

    override fun getWindowSerializer(executionConfig: ExecutionConfig): TypeSerializer<TimeWindow> {
        return TimeWindow.Serializer()
    }

    override fun isEventTime(): Boolean {
        return true
    }

    companion object {
        private const val serialVersionUID = 1L
        fun of(size: Time, maxOutOfOrderness: Time): VoiceWindowAssigner {
            return VoiceWindowAssigner(size.toMilliseconds(), 0L, maxOutOfOrderness)
        }

        fun of(size: Time, offset: Time, maxOutOfOrderness: Time): VoiceWindowAssigner {
            return VoiceWindowAssigner(size.toMilliseconds(), offset.toMilliseconds(), maxOutOfOrderness)
        }
    }

    init {
        if (offset in 0L until size) {
            this.size = size
            this.offset = offset
            this.maxOutOfOrderness = maxOutOfOrderness.toMilliseconds()
        } else {
            throw IllegalArgumentException("VoiceWindowAssigner parameters must satisfy 0 <= offset < size")
        }
    }
}
