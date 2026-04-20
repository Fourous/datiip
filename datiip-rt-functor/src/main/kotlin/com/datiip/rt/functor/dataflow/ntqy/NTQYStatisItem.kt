package com.datiip.rt.functor.dataflow.ntqy

class NTQYStatisItem {
    var itemName: String? = null
    var itemType: String? = null
    var total = 0
    var `in` = 0
    var out = 0
    var call = 0
    var answer = 0
    var sendSMS = 0
    var receiveSMS = 0
    var surfInternet = 0

    constructor() {}
    constructor(itemName: String?, itemType: String?) {
        this.itemName = itemName
        this.itemType = itemType
    }
}
