package com.datiip.rt.functor.dataflow.voice.correlation

import org.apache.flink.api.common.ExecutionConfig
import org.apache.flink.api.common.typeutils.TypeSerializer
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows
import org.apache.flink.streaming.api.windowing.assigners.WindowAssigner
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.triggers.ProcessingTimeTrigger
import org.apache.flink.streaming.api.windowing.triggers.Trigger
import org.apache.flink.streaming.api.windowing.windows.TimeWindow

/**
 * @ClassName VoiceProcessTimeWindowAssigner
 * @Description
 * @Author huyukang
 * @Date 2022/3/15  16:41
 **/

class VoiceProcessTimeWindowAssigner private constructor(size: Long, offset: Long, maxOutOfOrderness: Long) :
    WindowAssigner<Any, TimeWindow>() {
    private var size: Long = 0
    private var offset: Long = 0
    private var maxOutOfOrderness: Long = 0
    override fun assignWindows(element: Any, timestamp: Long, context: WindowAssignerContext): Collection<TimeWindow> {
        val now = context.currentProcessingTime
        val start = TimeWindow.getWindowStartWithOffset(now, offset, size)
        return listOf(TimeWindow(start, start + size))
    }

    override fun getDefaultTrigger(env: StreamExecutionEnvironment): Trigger<Any, TimeWindow> {
        return VoiceProcessTimeTrigger.create(maxOutOfOrderness)
    }

    override fun toString(): String {
        return "TumblingProcessingTimeWindows($size)"
    }

    override fun getWindowSerializer(executionConfig: ExecutionConfig): TypeSerializer<TimeWindow> {
        return TimeWindow.Serializer()
    }

    override fun isEventTime(): Boolean {
        return false
    }

    companion object {
        private const val serialVersionUID = 1L
        fun of(size: Time, maxOutOfOrderness: Time): VoiceProcessTimeWindowAssigner {
            return VoiceProcessTimeWindowAssigner(size.toMilliseconds(), 0L, maxOutOfOrderness.toMilliseconds())
        }

        fun of(size: Time, offset: Time, maxOutOfOrderness: Time): VoiceProcessTimeWindowAssigner {
            return VoiceProcessTimeWindowAssigner(size.toMilliseconds(), offset.toMilliseconds(), maxOutOfOrderness.toMilliseconds())
        }
    }

    init {
        if (offset in 0L until size) {
            this.size = size
            this.offset = offset
            this.maxOutOfOrderness = maxOutOfOrderness
        } else {
            throw IllegalArgumentException("TumblingProcessingTimeWindows parameters must satisfy  0 <= offset < size")
        }
    }
}
