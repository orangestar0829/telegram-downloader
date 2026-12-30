# 原生媒体连接诊断

本次只增加事件级日志，不修改连接数、窗口、限流、实际重连/重试、
代理、暂停、存盘或者下载调度。不新增请求、定时任务或逐块日志。
原 `[下载完成]` 及小时统计格式保持原样。

## 关联连接事件

现有 `[网络诊断] 原生媒体专线｜...` 事件保留原文，
新增 `｜media_diag` 后以空格分隔 `key=value` 诊断字段。
字段无法可靠取得时写 `unknown`，而不是猜测。

* `dc` 是本媒体池的数据中心；`pool_id` 是该 DC 当前**原媒体连接
  代际**登记时随机产生的本地标签，不是全账号 session ID。
  `role=original` 不代表一定是账号主控制连接，可能是该 DC 的
  已有媒体发送者。原连接代际切换会登记新 pool_id。
* `sender_id` 标记该池原发送者或一次分配的额外逻辑发送者，
  与 auth_key、用户 ID、地址、文件名、会话数据无关。
  `role=extra` 在实际建连之前就可有分配 ID，不能把分配总数
  当作物理连接数。标签只用于当前日志里的相关性，不是跨进程身份。
  `pool_age_s`、`sender_observed_age_s` 从池登记、原发送者登记或
  额外发送者分配以来用单调时钟计算，不是 TCP/代理物理 socket 寿命。
* `event=pool_start/pool_end` 表示登记和结束该池。
  `allocate → dial_begin → connect_return → first_reply → ready`
  分别是登记分配、实际调用连接、调用返回且发送者已连接、
  首个成功的真实媒体 RPC 结果（也可能是 CDN redirect）、成为可用路线。
  不一定每次分配都会经过所有阶段。
  `setup_error/setup_cancelled/refused/endpoint_unavailable`、
  `retire/close_requested/close_begin/close_error/close_return/member_removed`
  表示真实观察到的不同阶段；`reason` 是既有代码路径的枚举，
  例如 `original_generation_changed`、`original_loop_ended`、
  `timeout_retirement`、`idle`、`native_disconnected`、
  `endpoint_unverified`、`account_stop`。
  多条事件可以属于同一发送者；不能把这些行数相加当作关闭次数。
  `close_return` 只是原 close 调用返回，`member_removed` 只是退出池成员账本，
  都不是物理 FD 关闭证明。
* `pool_registered=yes/no` 表示当时该 DC 当前池是否就是这个代际。
  `routes` 是已登记路线数，`active_routes` 是当时当前未关闭池中仍
  符合现有 route.current() 观察的路线数；
  `members` 是该代际成员账本数，`ready_members` 是其中已 ready
  且不在退休过程的成员数。连接过渡中的已登记路线和可用成员数可能不同。
* `tracked_count/bytes` 是相应 sender 原有 raw Future 跟踪表快照；
  完成 Future 的清账回调可能尚未运行。
  `raw_unsettled_count/bytes` 只包含 exact raw Future 尚未 done 的请求；
  `packed_tracked_count/bytes` 是已首次真实打包的 tracked 请求；
  `packed_unsettled_count/bytes` 是其与尚未 done 的交集。
  字节为原请求许可大小，不是网络接收字节。以上均不包括未接纳的队列、
  选路意向或服务器等待中保留的独立份额，也不代表账号/DC总预算。
  `raw_permit_generation=current/previous/mixed/none/unknown` 比较
  未完成 permit 记录的发送循环与当前循环，不推断旧请求的物理重传位置。
  旧 pool_end 的快照仍是该逻辑 sender 当时的跟踪表，因此不等于
  原代际专属请求统计；通过 pool_registered 与 permit 代际字段辅助理解。
* `error_class` 只显示原路径真实获得的异常类名（或 unknown），
  不含异常正文。共享授权异常可能是多条额外连接共同退休的决策原因，
  并不表示每条额外连接都亲自收到了该异常。
  `terminal/terminal_class` 只在原池登记或额外连接真实建立时已观察到
  pending terminal Future，且随后该确切 Future 和发送循环仍匹配，
  sender 已不连接、connection 为 None、Future 真实完成时才记录
  complete/error/cancelled。未建立、健康连接、旧代际或未知证据均写
  unknown；不访问可能创建初始完成 Future 的属性 getter。
  terminal 结果可能包含程序主动关闭时给原请求的本地异常，
  因此**不代表服务器或代理实际故障原因**。

既有 ReplyWatch “超过...秒没有收到响应” 日志追加
`event=reply_watch_restart`、`reason=reply_timeout/blocked_orphans`。
只在已有决定的位置读取快照，不改变是否重连。能够精确匹配当前池、
发送者、循环代际时填入相关 ID，否则 unknown。另列
`lost_count`、`lost_request_bytes`、`lost_scopes`、
`lost_permit_generation`，不列请求内容或文件清单。
该日志是启动恢复的原决定，不是新 TCP 连接成功或所有请求完成。
Telethon 原有通用失败、重连日志不因本次修改自动获得上述相关 ID；
不能把未标记的通用失败行直接归因于某个池或发送者。

## 大文件尾段进度

已有原生请求窗口文件级摘要在原生下载且已知大小至少 16 MiB 时
附加 `tail97_scope_exit_s`。只用现有实际下载进度回调的整数样本
（不是 UI 初始 0，也不依赖 UI 刷新节流）：观察先低于 97% 后第一次
达到或越过 97% 到实际媒体传输 scope 退出的单调时间。
`tail97_cross_done` 与 `tail97_total` 给出实际观察点对应的字节值，
不是插值得出的精确跨越点。首次样本便已到尾部、未越阈值或证据失效
时为 unknown。进度回退、总量改变/非法样本、实际重开写入及
分块回退会清掉原证据，整个当前文件传输 scope 的尾段计时始终保持
unknown，即使之后重新从低于阈值达到阈值也不会掩盖先前花掉的时间。
只有全新的文件传输 attempt 才可重新观察。
`tail97_resets`、`tail97_last_reset` 记录重置次数及最后原因。

`tail97_scope_exit_kind=normal/exception/cancelled` 只标记 scope
如何退出，原异常或取消照常传播。这里的时长可能包含写入、限速、
暂停、服务器等待及媒体收尾；即使 normal 也不代表最终成功，
故不是纯网络耗时、成功标志、
实际未请求字节或最终保存时间。不计后续最终保存/跨盘交接，
不适用于未知大小、小文件、非原生引擎或没有实际请求摘要的传输。
原成品完成日志保持不变。

排查现场时，按 DC、pool_id 和 sender_id 分组，比较事件顺序、
真实未结算请求与尾段进度。日志本身不能确认代理断链、丢包、
真实 TCP FD 寿命或服务端原因。需要与同时间的代理连接日志、
重连结果及网络观测取证结合，避免将并发等待和日志次数误当墙钟时间。
