package vm.model

import com.datiip.rt.util.HttpClient
import java.io.File

fun main() {
    val fileName = "C:\\Users\\liuzw.wuhan-90-PC\\Desktop\\huizhi\\code\\datiipRT\\datiip-rt-controller\\src\\main\\resources\\voice_merge\\vm-mission.json"
    val lines: List<String> = File(fileName).readLines()
    val stringBuffer = StringBuffer()
    lines.forEach{line -> stringBuffer.append(line + "\n")}
    println(stringBuffer.toString())
    val response = HttpClient.put("http://localhost:8083/missions/voiceMerge", stringBuffer.toString())
    println(response)
}
