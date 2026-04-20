package com.datiip.rt.common.function.metric

import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction
import org.apache.flink.streaming.api.functions.sink.SinkFunction
import org.slf4j.LoggerFactory
import sun.reflect.generics.reflectiveObjects.TypeVariableImpl
import java.lang.reflect.ParameterizedType
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit

/**
 * 批量异步写入metric数据算子
 * 此算子并不执行实际的写入逻辑，只作为批量写入控制。当数据达到指定的条数或者超过指定的间隔时间，存储的数据将被写入到指定的存储中
 *
 * created by Xiao Zeng on 2021/1/6
 */
class BatchSinkFunction<T : Metric>(
    val delegate: RichSinkFunction<T>,
    val counter: Counter<T>,
    val countLimit: Int = 30,
    val timeout: Long = TimeUnit.SECONDS.toMillis(10)
) : RichSinkFunction<T>() {

    private val logger = LoggerFactory.getLogger(BatchSinkFunction::class.java)

    /**
     * 由于sink function并行度为1，且为单线程执行，此处不需要同步或者使用同步集合
     *
     * key ---> metricID
     * value ---> 最后写入时间戳
     */
    private val timestampM: MutableMap<String, Long> = mutableMapOf()

    /**
     * 定时调度线程，每隔一定时间检查一次metric数据的超时情况
     * 如果写入超时将触发metric数据的写入
     */
    @Transient
    private lateinit var scheduler: ScheduledExecutorService

    /**
     * 初始化定时调度线程
     */
    @Suppress("UNCHECKED_CAST")
    override fun open(parameters: Configuration) {
        logger.info("start open batch sink configuration........")
        delegate.open(parameters)
        logger.info("batch sink configuration opened.")
        logger.info("start initializing timeout scheduler service........")
        // 使用单线程进行任务的定时调度
        scheduler = Executors.newSingleThreadScheduledExecutor()
        // 每隔timeout时间间隔监测一次数据超时情况
        scheduler.scheduleAtFixedRate({
            try {
                logger.info("scanning for timeout.")
                for (entry in timestampM.entries) {
                    // 获取子类metric的实际类型
                    val type = (this.javaClass.genericSuperclass as ParameterizedType).actualTypeArguments[0]
                    val typeVariable = type as TypeVariableImpl<Class<T>>
                    // 拿到子类metric的class
                    val clazz = typeVariable.bounds[0] as Class<T>
                    // 通过子类class的构造器创建该对象
                    // ps: 子类必须有一个包含两个参数的构造器，否则会初始化失败
                    // 第一个参数为String类型、第二个参数为Long类型
                    val constructor = clazz.getConstructor(String::class.java, Long::class.java)
                    val value = constructor.newInstance(entry.key, 0)
                    if (timeout(value)) {
                        // 如果数据累计到了一定时间，将会清空重制现有的计数器，并将累计数据条数发送给子类实现，并更新最后写入时间
                        logger.info("start batch due to timeout sinking...")
                        this.invoke(value, null)
                        logger.info("batch sink due to timeout finished, and timestamp updated.")
                    }
                }
                logger.info("scanning for timeout finished.")
            } catch (e: Exception) {
                logger.info("scanning for timeout exceptionally.")
                logger.info(ExceptionUtils.getStackTrace(e))
            }
        }, 0, TimeUnit.MILLISECONDS.toSeconds(timeout), TimeUnit.SECONDS)
        logger.info("timeout scheduler service initialized successfully, it will check every $timeout milliseconds.")
    }

    override fun close() {
        logger.info("start closing batch sink function........")
        delegate.close()
        logger.info("batch sink function closed.")
    }

    /**
     * 判断已累积的数据条数是否达到指定阈值
     *
     * @param value metric统计数据， 由[Metric.metricID]进行唯一识别
     */
    private fun exceedLimit(value: T): Boolean {
        val count = counter.getCount(value)
        return count >= countLimit
    }

    /**
     * 判断该metric对应的数据是否超时
     * 如果在指定的时间间隔之后一直没有收到metric数据，此处超时判断为true
     * 最后的一条metric数据到来时间只会在 [invoke]中触发
     *
     * @param value metric统计数据， 由[Metric.metricID]进行唯一识别
     */
    private fun timeout(value: T): Boolean {
        val metricID = value.metricID
        val current = System.currentTimeMillis()
        var lastTimestamp = timestampM[metricID]
        if (lastTimestamp == null) {
            lastTimestamp = current
            timestampM[metricID] = lastTimestamp
        }
        return current - lastTimestamp >= timeout
    }

    /**
     * 批量写入metric数据
     *
     * @param value metric统计数据， 由[Metric.metricID]进行唯一识别
     * @param context flink执行环境，此方法由flink调度时会注入context，由定时任务触发时context为null
     *
     */
    override fun invoke(value: T, context: SinkFunction.Context<*>?) {
        // 根据metricID累加数量
        counter.inc(value)
        if (exceedLimit(value) || timeout(value)) {
            logger.info("start batch sinking...")
            val metricID = value.metricID
            value.delta = counter.getCount(value)
            // 重置metric计数器
            counter.dec(value)
            // 如果超过最大条数限制或者超时，写入数据到外部存储
            delegate.invoke(value, context)
            // 更新最后写入时间
            timestampM[metricID] = System.currentTimeMillis()
            logger.info("batch sink finished, and timestamp updated.")
        }
    }
}
