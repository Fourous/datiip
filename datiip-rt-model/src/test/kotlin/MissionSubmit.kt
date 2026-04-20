/**
 * created by Xiao Zeng on 2021/8/27
 */
import com.datiip.rt.util.HttpClient

/**
 * created by Xiao Zeng on 2020/5/6
 */
fun main() {
    val complement = "{\n" +
        "    \"id\": \"voiceSplitCorrelation3min_2\",\n" +
        "    \"modelID\": \"voiceSplitCorrelation3min\",\n" +
        "    \"startTime\": \"2020-03-27 00:00:00\",\n" +
        "    \"endTime\": \"2100-03-27 00:00:00\",\n" +
        "    \"modelMission\": {\n" +
        "       \"runlets\": [\n" +
        "\t\t\t{\n" +
        "\t\t\t\t\"name\": \"runlet1\",\n" +
        "\t\t\t\t\"functors\": [\n" +
        "\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\"name\": \"func-1\",\n" +
        "\t\t\t\t\t\t\"functor\": \"filter\",\n" +
        "\t\t\t\t\t\t\"properties\": {\n" +
        "\t\t\t\t\t\t\t\"rules\": [\n" +
        "\t\t\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\t\t\"criteria_and\": [\n" +
        "\t\t\t\t\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\"name\": \"filterRule1\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\"functor\": \"NotEmpty\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\"inColumns\": [\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\t\"voice_keya\"\n" +
        "\t\t\t\t\t\t\t\t\t\t\t],\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\"properties\": {\n" +
        "\t\t\t\t\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t\t\t\t]\n" +
        "\t\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t\t]\n" +
        "\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t}\n" +
        "\t\t\t\t]\n" +
        "\t\t\t},\n" +
        "\t\t\t{\n" +
        "\t\t\t\t\"name\": \"runlet2\",\n" +
        "\t\t\t\t\"functors\": [\n" +
        "\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\"name\": \"func-2\",\n" +
        "\t\t\t\t\t\t\"functor\": \"filter\",\n" +
        "\t\t\t\t\t\t\"properties\": {\n" +
        "\t\t\t\t\t\t\t\"rules\": [\n" +
        "\t\t\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\t\t\"criteria_and\": [\n" +
        "\t\t\t\t\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\"name\": \"filterRule1\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\"functor\": \"NotEmpty\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\"inColumns\": [\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\t\"voice_keyb\"\n" +
        "\t\t\t\t\t\t\t\t\t\t\t],\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\"properties\": {\n" +
        "\t\t\t\t\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t\t\t\t]\n" +
        "\t\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t\t]\n" +
        "\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t}\n" +
        "\t\t\t\t]\n" +
        "\t\t\t},\n" +
        "\t\t\t{\n" +
        "\t\t\t\t\"name\": \"runlet3\",\n" +
        "\t\t\t\t\"functors\": [\n" +
        "\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\"name\": \"voiceSplitCorrelation\",\n" +
        "\t\t\t\t\t\t\"functor\": \"voiceSplitCorrelation\",\n" +
        "\t\t\t\t\t\t\"properties\": {\n" +
        "\t\t\t\t\t\t\t\"windowSize\":\"3\",\n" +
        "\t\t\t\t\t\t\t\"timeUnit\":\"MINUTES\",\n" +
        "\t\t\t\t\t\t\t\"timeColumnA\":\"log_ts\",\n" +
        "\t\t\t\t\t\t\t\"timeColumnB\":\"log_ts\",\n" +
        "\t\t\t\t\t\t\t\"conditionColumns\": [\n" +
        "\t\t\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\t\t\"stream\": \"filter\",\n" +
        "\t\t\t\t\t\t\t\t\t\"columns\": [\"sid\",\"voice_seq\"]\n" +
        "\t\t\t\t\t\t\t\t},\n" +
        "\t\t\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\t\t\"stream\": \"filter\",\n" +
        "\t\t\t\t\t\t\t\t\t\"columns\": [\"sid\",\"voice_seq\"]\n" +
        "\t\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t\t]\n" +
        "\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t}\n" +
        "\t\t\t\t]\n" +
        "\t\t\t}\n" +
        "\t\t]\n" +
        "    },\n" +
        "    \"diversionMission\": {\n" +
        "        \"conditions\": [\n" +
        "        ]\n" +
        "    },\n" +
        "    \"notify\": \"\",\n" +
        "\t\"userID\":\"admin\"\n" +
        " }"
    val response = HttpClient.put("http://localhost:8083/missions/voiceSplitCorrelation3min_2", complement)
    println(response)
}
