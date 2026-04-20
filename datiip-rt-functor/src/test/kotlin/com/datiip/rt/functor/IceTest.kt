package com.datiip.rt.functor

import Ice.Communicator
import Ice.Current
import Ice.ObjectAdapter
import Ice.Util
import com.datiip.rt.functor.outlet.ice.IceClient
import com.datiip.rt.functor.outlet.ice.chanel.ChannelPrx
import com.datiip.rt.functor.outlet.ice.chanel.Message
import com.datiip.rt.functor.outlet.ice.chanel.MessageData
import com.datiip.rt.functor.outlet.ice.chanel._ChannelDisp
import org.slf4j.LoggerFactory

/**
 * created by Xiao Zeng on 2020/4/15
 */
class IceTest {
    private val logger = LoggerFactory.getLogger(IceTest::class.java)
    private lateinit var request: Communicator
    private lateinit var response: Communicator
    private lateinit var adapter: ObjectAdapter

    fun listening() {
        var iceConfigFile = "ice.conf"
        val iceUrl = Thread.currentThread().contextClassLoader.getResource("ice.conf")
        if (iceUrl != null) {
            iceConfigFile = iceUrl.path
            logger.info("ice config file: $iceConfigFile")
        }
        logger.info("ice config: $iceConfigFile")
        request = Util.initialize(arrayOf("--Ice.Config=$iceConfigFile"))
        response = Util.initialize(arrayOf("--Ice.Config=$iceConfigFile"))
        adapter = request.createObjectAdapterWithEndpoints("MatrixClient.MRService", "tcp -p 40001")
        adapter.add(IceService(), request.stringToIdentity("MatrixClient.MRService"))
        adapter.activate()
    }

    fun close() {
        adapter.deactivate()
        adapter.destroy()
        request.shutdown()
        request.destroy()
        response.shutdown()
        response.destroy()
    }

    internal class IceService : _ChannelDisp() {
        override fun call(msg: Message, chan: ChannelPrx?, __current: Current): Message {
            println(msg.content)
            println(msg.data.text)
            val resp = Message()
            resp.content = "success"
            resp.flag = 0
            resp.data = MessageData()
            resp.data.text = "success"
            return resp
        }

        override fun cast(msg: Message, chan: ChannelPrx?, __current: Current) {
            println(msg.content)
            println(msg.data.text)
        }

    }
}

fun main() {
    val iceClient = IceTest()
    iceClient.listening()
//    val data: MutableMap<String, Any> = mutableMapOf()
//    data["phone"] = "123"
//    data["city"] = "WH"
//    data["imsi"] = "8613216486151325132"
//    data["imei"] = "4610214155615614415"
//    val client = IceClient.getInstance()
//    client.send("MatrixClient.MRService :tcp -h localhost -p 40000", client.convertToIceMessage("test", "123456", data))
//    client.close()
//    iceClient.close()
}
