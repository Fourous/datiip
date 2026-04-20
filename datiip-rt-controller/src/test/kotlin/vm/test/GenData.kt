package vm.test

import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import java.io.File
import java.util.*

object GenDat {
    @JvmStatic
    @Throws(Exception::class)
    fun main(args: Array<String>) {
        // 创建配置文件
        val props = Properties()
        props.setProperty("bootstrap.servers", "12.14.147.213:6667,12.14.147.214:6667,12.14.147.215:6667")
        props.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
        props.setProperty("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
        // 创建kafka的生产者
        val messageProducer = KafkaProducer<String, String>(props)
        // 循环遍历数据
        var i = 0
        val fileName = "C:\\Users\\liuzw.wuhan-90-PC\\Desktop\\huizhi\\code\\datiipRT\\datiip-rt-controller\\src\\main\\resources\\voice_merge\\log_data.txt"
        val lines: List<String> = File(fileName).readLines()

        lines.forEach{ line ->
            val producerRecord = ProducerRecord<String, String>("voice_split_topic",
                line)
            messageProducer.send(producerRecord)
            println("$line")
            Thread.sleep((1000 * Random().nextInt(3)).toLong() + 1L)
        }
    }
}
