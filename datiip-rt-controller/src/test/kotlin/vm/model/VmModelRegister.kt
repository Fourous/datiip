package vm.model

import com.datiip.rt.util.HttpClient
import java.io.File

fun main() {
    val fileName = "C:\\Users\\liuzw.wuhan-90-PC\\Desktop\\huizhi\\code\\datiipRT\\datiip-rt-controller\\src\\main\\resources\\voice_merge\\vm-model.json"
    val lines: List<String> = File(fileName).readLines()
    val stringBuffer = StringBuffer()
    lines.forEach{line -> stringBuffer.append(line + "\n")}
    println(stringBuffer.toString())
    //val response = HttpClient.put("http://localhost:8083/models/voiceMerge", stringBuffer.toString())
    val response = HttpClient.put("http://localhost:2224/datiiprt/models/voiceMerge", stringBuffer.toString())
    println(response)
}
