"""恢复演练工具包：针对本机三个替身服务的恢复/切回演练。

拓扑（每个演练模式一套，全部绑定 127.0.0.1）：

* 原站 origin  x3：order / payment / inventory（事故前承载流量）
* 恢复站替身 recovery x3：同名三个替身服务（故障后接管流量）
* 下游 downstream x1：接收写入推送（幂等去重 + 可脚本化故障）
* 流量入口 director x1：按 traffic-pointer.json 把 /<service>/... 反向代理到当前站点

切回条件只从三类证据推导：发布指针、数据库检查点、业务对账；
存活探测（/health 200）只记录，不作为完成条件。
"""

__version__ = "1.0.0"
