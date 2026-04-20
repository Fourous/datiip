/**
 * created by Xiao Zeng on 2021/8/27
 */
import com.datiip.rt.util.HttpClient

/**
 * created by Xiao Zeng on 2020/5/6
 */
fun main() {
    val complement = "{\n" +
        "        \"id\": \"delayRateCalculation_mission11111111\",\n" +
        "        \"modelID\": \"delayRateCalculation_test1111111\",\n" +
        "        \"startTime\": \"2020-03-27 00:00:00\",\n" +
        "        \"endTime\": \"2100-03-27 00:00:00\",\n" +
        "        \"modelMission\": {\n" +
        "\t\t\t\"runlets\": [\n" +
        "\t\t\t\t{\n" +
        "\t\t\t\t\t\"name\": \"runlet1\",\n" +
        "\t\t\t\t\t\"functors\": [\n" +
        "\t\t\t\t\t\t{ \n" +
        "\t\t\t\t\t\t\t\"name\": \"pickMetricJsonCompletion\", \n" +
        "\t\t\t\t\t\t\t\"functor\": \"pickMetricJsonCompletion\", \n" +
        "\t\t\t\t\t\t\t\"properties\": {\n" +
        "\t\t\t\t\t\t\t\t\"timeOut\": \"3\",\n" +
        "\t\t\t\t\t\t\t\t\"timeUnit\": \"MINUTES\",\n" +
        "\t\t\t\t\t\t\t\t\"capacity\":\"100\"\n" +
        "\t\t\t\t\t\t\t} \n" +
        "\t\t\t\t\t\t} \n" +
        "\t\t\t\t\t]\n" +
        "\t\t\t\t},\n" +
        "\t\t\t\t{\n" +
        "\t\t\t\t\t\"name\": \"runlet2\",\n" +
        "\t\t\t\t\t\"functors\": [\n" +
        "\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\"name\": \"func-1\",\n" +
        "\t\t\t\t\t\t\t\"functor\": \"metricParse\",\n" +
        "\t\t\t\t\t\t\t\"properties\": {\n" +
        "\t\t\t\t\t\t\t\t\"jsonColumn\":\"completionColumn\"\n" +
        "\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t]\n" +
        "\t\t\t\t},\n" +
        "\t\t\t\t{\n" +
        "\t\t\t\t\t\"name\": \"runlet3\",\n" +
        "\t\t\t\t\t\"functors\": [\n" +
        "\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\"name\": \"func-2\",\n" +
        "\t\t\t\t\t\t\t\"functor\": \"delayRateCalculation\",\n" +
        "\t\t\t\t\t\t\t\"properties\": {\n" +
        "\t\t\t\t\t\t\t\t\"timeDimention\":\"60\",\n" +
        "\t\t\t\t\t\t\t\t\"resources\":[\n" +
        "\t\t\t\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\t\t\t\"resourceID\":\"metricParse\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\"beginTimeColumn\":\"beginTime\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\"busiBeginTimeColumn\":\"busiBeginTime\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\"metricIdColumn\":\"metricId\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\"dataSourceColumn\":\"dataSource\"\n" +
        "\t\t\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t\t\t],\n" +
        "\t\t\t\t\t\t\t\t\"delayMetrics\":[\"datiip.etl-tools.standardall_flow_incr\",\"datiip.bdjr.standardall_flow_incr\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\"datiip.broaddb-lte.standardall_flow_incr\",\"datiip.bdjr.loadkafka_flow_incr\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\"datiip.etl.flow_incr\",\"datiip.broaddb-lte.loadkafka_flow_incr\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\"datiip.hive-loader.loadhive_flow_incr\",\"rtw.flink.flow_incr\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\"storage.loadhbase.load_hbase_flow_incr\",\"datiip.etl-tools.loadkafka_flow_incr\"]\n" +
        "\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t]\n" +
        "\t\t\t\t}\n" +
        "\t\t\t]\n" +
        "\t\t},\n" +
        "\t\t\"diversionMission\": {\n" +
        "\t\t},\n" +
        "\t\t\"notify\": \"\",\n" +
        "\t\t\"userID\":\"admin\"\n" +
        "    }"
    val response = HttpClient.put("http://localhost:2224/datiiprt/missions/delayRateCalculation_mission11111111", complement)
    println(response)
}
