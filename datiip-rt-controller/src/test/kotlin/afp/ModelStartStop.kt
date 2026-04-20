import com.datiip.rt.util.HttpClient

/**
 * created by Xiao Zeng on 2020/5/6
 */
fun main() {
    val modelAction = "{\"modelID\":\"audioFingerPrintIdentifyV2\",\"action\":\"start\"}"

    val response = HttpClient.post("http://localhost:8083/models/audioFingerPrintIdentifyV2", modelAction)
    println(response)


    //维表oracle关联
    /*val modelAction = "{\"modelID\":\"jdbcCacheAsync1\",\"action\":\"start\"}"

    val response = HttpClient.post("http://localhost:8081/models/jdbcCacheAsync1", modelAction)
    println(response)*/

}
