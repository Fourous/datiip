/**
 * created by Xiao Zeng on 2021/3/24
 */
import com.datiip.rt.util.HttpClient

/**
 * created by Xiao Zeng on 2020/5/6
 */
fun main() {
    val complement = "{\n" +
        "    \"id\": \"redisValueKeyAsync11\",\n" +
        "    \"modelID\": \"redisValueKeyAsync\",\n" +
        "    \"startTime\": \"2020-03-27 00:00:00\",\n" +
        "    \"endTime\": \"2100-03-27 00:00:00\",\n" +
        "    \"modelMission\": {\n" +
        "\t\t\"runlets\": [\n" +
        "\t\t\t{\n" +
        "\t\t\t   \"name\": \"runlet1\",\n" +
        "\t\t\t\t  \"functors\": [\n" +
        "\t\t\t\t\t{ \n" +
        "\t\t\t\t\t\t\"name\": \"redisValueKeyAsync\", \n" +
        "\t\t\t\t\t\t\"functor\": \"redisValueKeyAsync\", \n" +
        "                    \"properties\": {\n" +
        "                        \"conditionColumns\": [\"ci\"],\n" +
        "                        \"keyPrefix\": \"R-440100-1000000017\",\n" +
        "                        \"keySeperator\": \"@\",\n" +
        "                        \"clusterEnabled\": \"false\",\n" +
        "                        \"hosts\": \"192.192.185.63:6379\",\n" +
        "                        \"cacheExpire\": \"3000\",\n" +
        "                        \"cacheCapacity\": \"100000\",\n" +
        "                        \"failCacheExpire\": \"600\",\n" +
        "                        \"forceOverwrite\": \"false\",\n" +
        "                        \"timeOut\": \"3\",\n" +
        "                        \"timeUnit\": \"MINUTES\",\n" +
        "                        \"capacity\":\"100\"\n" +
        "                    }\n" +
        "\t\t\t\t\t} \n" +
        "\t\t\t\t]\n" +
        "\t\t\t}\n" +
        "\t\t]\n" +
        "\t},\n" +
        "\t\"diversionMission\": {\n" +
        "\t\t\"conditions\": [\n" +
        "\t\t\t{\n" +
        "\t\t\t\t\"filterType\": \"or\",\n" +
        "\t\t\t\t\"resources\": [\n" +
        "\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\"name\": \"R-440100-1000000017\",\n" +
        "\t\t\t\t\t\t\"fields\": [\n" +
        "\t\t\t\t\t\t\t\"usernum\",\n" +
        "\t\t\t\t\t\t\t\"relatenum\"\n" +
        "\t\t\t\t\t\t]\n" +
        "\t\t\t\t\t}\n" +
        "\t\t\t\t],\n" +
        "\t\t\t\t\"diversionType\": \"usernum\",\n" +
        "\t\t\t\t\"targets\": \"15511112222,15522223333,15533334444,15871797071\"\n" +
        "\t\t\t}\n" +
        "\t\t]\n" +
        "\t},\n" +
        "   \"notify\": \"\"\n" +
        "}"
    val response = HttpClient.put("http://localhost:8081/missions/redisValueKeyAsync11", complement)
    println(response)
}
