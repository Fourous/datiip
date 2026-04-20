package com.datiip.rt.functor.dataflow.pickingmetric

import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.clients.consumer.ConsumerConfig

/**
 * @ClassName MetricContent
 * @Description
 * @Author huyukang
 * @Date 2021/10/26  16:04
 **/
const val KAFKA_PREFIX = "kafka."
const val BOOTSTRAP_SERVERS = KAFKA_PREFIX + CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG
const val TOPICS = KAFKA_PREFIX + "topics"
const val TOPICS_REGEX = "$TOPICS.regex"
const val KAFKA_CONSUMER_PREFIX = KAFKA_PREFIX + "consumer."
const val GROUP_ID = KAFKA_CONSUMER_PREFIX + ConsumerConfig.GROUP_ID_CONFIG
const val DEFAULT_GROUP_ID = "metric"
const val POLL_TIMEOUT = "pollTimeout"
const val DEFAULT_POLL_TIMEOUT = 1000L
const val DEFAULT_AUTO_COMMIT = "false"
const val DEFAULT_KEY_DESERIALIZER = "org.apache.kafka.common.serialization.StringDeserializer"
const val DEFAULT_VALUE_DESERIALIZER = "org.apache.kafka.common.serialization.ByteArrayDeserializer"

// flume event headers
const val TOPIC_HEADER = "topic"
const val TIMESTAMP_HEADER = "timestamp"

const val BATCH_SIZE = "batchSize"
const val DEFAULT_BATCH_SIZE = 1000

const val REPORT_INTERVAL = "reportInterval"
const val DEFAULT_REPORT_INTERVAL = 600L // seconds

const val SOURCE_DATE_FORMAT = "sourceDateFormat"
const val DEFAULT_SOURCE_DATE_FORMAT = "yyyyMMddHHmmss"

const val TARGET_DATE_FORMAT = "targetDateFormat"
const val DEFAULT_TARGET_DATE_FORMAT = "yyyy-MM-dd HH:mm:ss"

const val JOB_URL = "jobUrl"
const val TABLE_URL = "tableUrl"

const val METRIC_NAME = "metric_name"

const val NODE_ID = "node_id"
const val METRIC_ID = "metric_id"
const val METRIC_VALUE = "metric_value"
const val METRIC_TYPE = "metric_type"
const val AREA_CODE = "area_code"
const val BEGIN_TIME = "begin_time"
const val END_TIME = "end_time"
const val DATA_SOURCE = "data_source"
const val SOURCE_NAME = "source_name"
const val TABLE_NAME = "table_name"
const val JOB_NAME = "job_name"
const val JOB_TYPE = "job_type"
const val LET_NAME = "let_name"
const val LET_TYPE = "let_type"
const val DB_ID = "db_id"
const val NETWORK = "network"
const val SPCODE = "spcode"
const val BUSI_BEGIN_TIME = "busi_begin_time"
const val BUSI_END_TIME = "busi_end_time"
const val ERROR_INFO = "error_info"
const val BATCH = "batch"
const val MEASURE_TIME_MEAN = "measure_time_mean"
const val MEASURE_TIME_MAX = "measure_time_max"
const val MEASURE_TIME_MIN = "measure_time_min"
const val RATE = "rate"

const val LOCAL_PATH = "local_path"
const val TOPIC = "topic"
const val CONSUMER_GROUP = "consumer_group"
