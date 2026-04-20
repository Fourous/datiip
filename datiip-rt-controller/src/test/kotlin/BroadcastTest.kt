import org.apache.flink.api.common.functions.RichMapFunction
import org.apache.flink.api.java.ExecutionEnvironment
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment

object BroadcastTest {
    @JvmStatic
    fun main(args: Array<String>) {
        val env = StreamExecutionEnvironment.getExecutionEnvironment()
        val dataset2 = env.fromElements("")
        env.fromElements("").map(
            object :RichMapFunction<String, String>() {
            override fun map(p0: String?): String {
                return ""
            }
        }).broadcast().connect(dataset2)


        //批执行环境
        val env2 = ExecutionEnvironment.getExecutionEnvironment()
        val dataset = env2.fromElements("")
        env2.fromElements("name").map(
            object :RichMapFunction<String, String>() {
                override fun open(parameters: Configuration?) {
                    super.open(parameters)
                }

                override fun map(p0: String?): String {
                    TODO("not implemented") //To change body of created functions use File | Settings | File Templates.
                }
            }).withBroadcastSet(dataset, "data")
    }
}
