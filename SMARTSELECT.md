# 灵犀（lingxi）— mihomo-smartselect 魔改内核

Fork 自 [vernesong/mihomo](https://github.com/vernesong/mihomo)（Smart 分支，基于 MetaCubeX/mihomo），只跟 Alpha 分支。2026-12-21 起内核名定为「灵犀」，版本串 `lingxi-日期+字母`（此前为 `alpha-smartselect-日期+字母`）；代码包名 `component/smartselect` 保留不变。
目标：把「节点智选」的评分与踢断逻辑搬进内核，拿到真实连接数据，实现 Surge 式选节点。选节点标准：只看速度和稳定，倍率不考虑。

## 功能特点

### 1. 真实连接遥测（component/smartselect）
- 记录每条 smart 组真实连接：节点、目标域名、首字节耗时、上下行字节、峰值吞吐、停滞、失败。
- 只读 API：`GET /smartselect/metrics`（每节点聚合：连接数、失败率、首字节中位、抖动、吞吐中位/峰值、是否冷却）、`GET /smartselect/events`（最近事件）。
- 性能开销小，连接结束时记录，不阻塞拨号路径。

### 2. 智选评分进 smart 组权重
- 抖动惩罚封顶 20ms；丢包惩罚默认 1% ≈ +12.8ms，可配 `smartselect-loss-penalty-ms`（Surge 约 50，默认不改）。k 版起衰减真实失败率（connections>=3）与上游重传率取 max 一并进惩罚；延迟因子 Exp(-eff/800) 占权重 0.4。
- 冷却期禁止带宽加分抵扣；被动带宽加分收窄并带时间衰减。
- 站点记忆：精确域名、域名后缀、ASN（prefer-asn 开时）三级记忆好用节点并加分（权重 1/0.7/0.5），慢传输同站自比免责；节点失败时三级 pin 一并删除。n 版起 Google/Microsoft/OpenAI 跨域名生态归同一逻辑站点（eco 键优先、权重 0.85），新站点 500ms 内并发连接复用同一首选出口。
- 首 512KB 突发耗时评分（n 版，对齐 Surge First-MB）：数据路径 atomic 累计下行、首次跨 512KB 记时间戳，连接结束随 Record 上报，每节点中位数（>=3 样本）参与评分；只罚超出首字节的增量传输时间（四分之一权重、上限 300ms 有效延迟），不与首字节双重惩罚。浏览器预连接空关（0 字节）中性忽略。o 版起突发采样加 10s 窗口上限：空闲长连接慢滴满 512KB 不采样（observe 超窗置哨兵 -1 并剥离 wrapper 恢复 splice），Record 与 state 加载双重过滤 >10s 脏样本。
- 不依赖 LightGBM（`uselightgbm: false`），评分可解释、可审计。
- 一键回滚：配置 `smartselect-disable: true` 回到上游原行为。
- 慢赢家让位 + 轻探索（m 版）：赢家真实首字节中位劣于同组最佳已采样节点超过相对阈值 max(组容差, 快节点中位 50%) 且持续 5 次成功记录（100% 通用相对指标，无节点名/地区/协议特化），主动释放 unwrap pin 并清站点记忆（每节点 10 分钟至多一次防乒乓）；选路时已采样快节点直接前置。低样本（<3 次成功）且探针延迟按同一相对阈值明显更低的新节点每组每 3 分钟至多放行 1 条真实连接探索采集样本（通用 epsilon-greedy 低频），避免新节点永不入选。

### 3. 拨号失败硬冷却（b 版关键修复）
- 拨号失败**同步**记冷却：立即 5 分钟，连续失败翻倍至 30 分钟，成功清零。下一次选择就跳过，不等异步统计。
- 冷却节点权重硬地板 0.05，选择全路径排除冷却节点（全组都冷却才兜底）。
- 失败记录在权重计算之前，失败立即删站点 pin，避免反复撞同一死入口。
- 冷启动排序：冷却垫底；探针延迟已知且差超过容差时低延迟优先探索（e 版），容差内/延迟未知时有成功记录优先、无探针数据垫底。

### 4. 优选集 + 同连接失败重试（c 版，Surge 机制）
- smart 组维护优选集（候选前 3）；pin 列表不足 3 时补位到优选集，首选节点拨号失败时在**同一次连接内**立刻换下一个优选节点重试（最多 2 次），用户无感；失败节点照常同步进冷却、删 pin。
- 防风暴：TCP 只在优选集内顺序重试，候选多于 3 时并行尾批仍是最后手段；UDP 只重试 1 次（共 2 个节点），避免重复 NAT 映射。
- 开关 `smartselect-retry` 默认开，`smartselect-retry: false` 关；metrics 新增 `retries`/`retrySuccess`/`retryEnabled`/`lossPenaltyMs` 计数。

### 5. 停滞踢断（默认关）
- 配置 `smartselect-kick: true` 开启；停滞窗口可配（默认 8 秒）。
- 内核内关闭停滞连接触发客户端重连到更优节点；每次踢断写审计（metrics 的 kicks 数组 + 日志）。

### 6. 状态持久化（i 版）
- 节点聚合（首字节样本/峰值/成功数/未过期冷却）与三级站点记忆落盘 `smartselect_state.json`（`constant.Path.Resolve`，路由器即 `/etc/openclash/smartselect_state.json`），重启不再冷启动重积累；不存原始事件 ring 与 kicks，文件几十 KB 级。
- 首次 `Configure()` 且 enabled 时 `sync.Once` 加载一次，丢弃 >24h 未活跃节点、>6h 站点记忆与已过期冷却；文件缺失/损坏静默忽略不影响启动。
- 失败/连接计数时间衰减（j 版）：failures 半衰期 6h、connections 半衰期 24h（失败忘得更快，闲置节点失败率真降；等比衰减保比例无用），加载时按 lastSeen 距今先衰减；硬冷却/consecFails 不衰减。sites 上限 500 条 LRU 淘汰、nodes 上限 256、持久化样本每节点 32，落盘与加载都执行上限。
- `Record()`/`NoteFailure()` 变更置 dirty，后台每 5 分钟原子落盘（`.tmp`+rename）护闪存；k 版起 `executor.Shutdown()` 优雅退出时 Flush 一次；`SetPersistEnabled/SetPersistPath` 为开关/路径注入。

### 7. 决策日志 / 网络质量门控 / 临时避让（p 版）
- Smart Decisions：内存环形队列 256 条记录关键决策 {time,group,site,from,to,reason}，reason 枚举 slow_pin_release/faster_peer/explore/fail_cooldown/retry_switch/avoid/net_unstable；`GET /smartselect/decisions?limit=100` 倒序只读，不落盘；相同决策 10s 内去重防选路类决策刷爆环。
- 网络质量门控：10s 窗口内跨组 >=3 个不同节点入口拨号失败（remote error 已剔除）判定本地宽带闪断，冻结学习 30s——暂停 failures/consecFails 累加与新硬冷却、不删站点/unwrap pin、不触发慢 pin 释放、Record 失败判定返回 false 不砍权重；metrics 新增 `networkUnstable`。30s 到期或任意拨号成功自动恢复。触发门控的那次失败本身也冻结。
- 临时避让：纯内存集合（group+node 或全局 node，重启清空、不落盘），选路 filterProxies/LessCandidate/FasterPeer/ExplorePick 跳过被避让节点，全组无其他可用时兜底放行且不记失败；API `GET/POST/DELETE /smartselect/avoid`（DELETE 全空清空全部），metrics 节点新增 `avoided`。

## 部署（OpenWrt + OpenClash）
- 编译：Go 1.26，`CGO_ENABLED=0 GOAMD64=v1 go build -tags with_gvisor`，linux-amd64。
- OpenClash 每次重启把 `/etc/openclash/clash` 软链重置回 `core/clash_meta`，魔改内核必须装到 `core/clash_meta` 位置，只切软链无效。
- 面板里点「内核更新」会冲掉魔改版，不要点。
- Smart 覆写保持开（smart_enable=1），LightGBM 关、数据收集关、容差 100、自动切换关、ASN 优先关。
- 回滚：原内核备份 mv 回 `core/clash_meta` 再重启 OpenClash。

## 维护约定（给后续维护的智能体/人）
1. 每次改动必须更新本文件「更新日志」，写清改了什么、为什么、验证证据。
2. 改动面最小化：新代码放 `component/smartselect/` 独立包，`smart.go` 只留钩子，不改协议 outbound 实现，方便跟上游 merge。
3. 上游 merge 每月跟一次 vernesong Alpha；冲突扩散到协议层时停下来报告。
4. 交付标准：源码 + 编译二进制 + 验证证据（单测/API 返回/日志），不接受只报「能跑」。
5. 选节点问题不许以「关 Smart 覆写」代替修内核。

## 更新日志

### lingxi-20261221s（2026-12-21，f0b4da0 八项审查修复；只编译验证、未部署，用户已切官方内核）
- ①并发失败升冷却：NoteFailure 冷却期内直接 return（只刷新 lastSeen/lastFailNote），并行拨号/重试的多次失败不再把 5 分钟逐级升到 30 分钟；冷却过期后再失败才正常升级。
- ②网络门控误判：noteEntryFailureLocked distinct 键由 group+node 改为 node，同一死节点在 3 个组失败只算 1 个，不再误判本地断网冻结学习。
- ③快而 flaky 的 peer 晋升：bestPeerLocked 先 decay，connections>=3 且衰减失败率 >20% 的节点不作晋升/释放落点（87% 失败率首字节再快也不选）。
- ④policy-priority 被延迟排序压过：LessCandidate 在冷却/避让/可疑健康守卫之后、探针延迟比较之前先比 Factor，用户显式优先级优先于延迟。
- ⑤陈旧样本永不刷新：ExplorePickSite 中 lastSeen 超 peerFreshWindow(30m) 的节点视为 stale，成功满 3 次也可再探索；「已采样不快就跳过」只对新鲜样本生效。
- ⑥unexpected EOF 误判正常关闭：isNormalClose 先排除 unexpected eof（截断流），再匹配 eof/ws closed 等干净关闭。
- ⑦目标站错误/取消删 unwrap pin：新增 ShouldDropUnwrapPin（节点自身故障才删），smart.go DialContext/ListenPacketContext 每批/每次尝试及收尾四处删 pin 全改走该谓词；remote error 与父 ctx 取消保 pin。
- ⑧设计：首字节同站点比较。nodeAgg 新增 siteFirst（comparableSiteKey=生态>后缀>host 归一，x.com 与 www.x.com 同键；每节点 <=32 站点 LRU、每站 <=16 样本）。FasterPeer/NoteSlowPin 已知站点时只比同站点中位，现任与 peer 各需 >=3 同站点样本，任一不足不主动换/不释放（探索负责采样本）；AdjustWeight 同站点样本足时用同站点中位、不足回退全局（权重非主动切换，取舍：避免冷站点权重失真）；ExplorePick 现任中位同样优先同站点。siteFirst 随 state 落盘（每节点 <=8 站点、每站 <=8 样本、仅 >=3 样本且 6h 内），防重启后 peer 无同站点样本而永不晋升。无站点（site="") 时保留全局中位旧行为。
- 验证：新增单测 TestSVersionFixes 逐条覆盖八项（并发 5 次失败 consec=1/冷却约 5m、过期后再失败升 10m；同节点 3 组不触发门控且各组正常冷却、3 个不同节点触发；87% 失败率 peer 不晋升、健康 peer 胜出；Factor 压延迟且可疑仍垫底；新鲜已证明不探索、陈旧可再探索；unexpected EOF 记真失败而干净关闭仍正常；ShouldDropUnwrapPin remote/取消保 pin、拨号失败/超时删 pin；跨站点/同站点样本不足不晋升不释放、补满 3 样本才晋升、现任同站点样本不足不晋升）。go test smartselect+outboundgroup 全过，vet 三包（smartselect/outboundgroup/hub-route）通过。编译 lingxi-20261221s（BuildTime=smart，-v 含 smart）验证通过；未部署路由器（用户已切官方 alpha-gbc76c13 并删残留）。

### lingxi-20261221r（2026-12-21，小补丁：老连接秒解冷却 + faster_peer 去重放宽）
- ①存量老连接秒解硬冷却（q 版晚高峰实证：Portland Reality 21:48:25 fail_cooldown 应冷 5 分钟，21:49:20 已 cd=false 重新接流）：节点进冷却前已建立的长连接正常关闭走 Record 成功清零 cooldownUntil。改法：nodeAgg 记 cooldownSetAt（NoteFailure/Record 失败/停滞冷却/RecordKick/持久化恢复五处写入）；Record 成功仅当连接建立时刻（e.Time-DurationMs）晚于 cooldownSetAt（冷却后新拨号成功，如全组冷却兜底）才清 cooldownUntil+consecFails，老连接关闭不解封。
- ②decisions 去重：faster_peer 多组多对每 15s 轮流写仍占环 96/100，窗口 15s→60s（其他 reason 保持 15s），慢 pin/冷却/重试记录留存更久。
- 验证：新增单测 TestRVersionCooldownAndDedup（老连接关闭不解封且 consecFails 保留、冷却后新连接成功解封清零、faster_peer@30s 抑制/@61s 重记、explore@16s 重记）；两处旧断言按 r 语义改成功事件时间为冷却后拨号；go test smartselect+outboundgroup 全过，vet 三包通过。部署 core/clash_meta 重启，/version=lingxi-20261221r（-v 含 smart），decisions/metrics 正常 networkUnstable=false，chatgpt 200、gstatic 204，kick 关，core 只有 clash_meta、/tmp 无残留。

### lingxi-20261221q（2026-12-21，三通用 Bug 修复：落点失真 / 拨号超时吞账 / 决策去重）
- ①慢 pin 释放 & FasterPeer 落点失真（21:05-21:22 实证：IPv6 死节点 alive=False 仍被选落点；东京 SaaS alive 却在 filtered 前 3 外、4 次释放 0 连接落过去）。改法：bestPeerLocked 只从调用方传入的当前存活候选集（AliveForTestUrl 且支持当前网络 TCP/UDP）选 peer，且要求近期新鲜样本（30 分钟）或探针延迟已知可达，陈旧僵尸不作落点；smart.go FasterPeerSiteCands 传全量存活 proxies（同 ExplorePickSite）不再截断 filtered，落点由既有前置逻辑进 filtered[0]/优选集前 3；NoteSlowPinSiteCands 同理只以存活候选为 peer。
- ②高危吞账：singleDialContext 旧条件 `!Canceled && ctx.Err()==nil` 把 per-dial WithTimeout 的 DeadlineExceeded 全吞（Portland Reality 4 分钟 8 次 retry_switch 却 fail=0）。改 smartselect.ShouldRecordDialError：只父 ctx 主动 Canceled（含并行拨号输家取消）跳过记账，单次拨号超时必走 NoteDialError 冷却 + recordConnectionStats；UDP 路径同谓词。
- ③decisions 去重：旧版仅比对环尾一条，多域名穿插失效（faster_peer 占 81%）。改按 (reason,group,from,to) 时间戳 map（不按 site 拆分），15s 内同类只记 1 条，map 超 512 清过期。
- 验证：新增单测 TestQVersionFixes（死节点不作落点/存活 peer 在 filtered 外可晋升/陈旧僵尸不晋升但探针可达可晋升/只有死 peer 时慢 pin 不释放/DeadlineExceeded 记账且冷却、父 Canceled 不记/穿插 faster_peer 去重 5 条压 1 条+异目标+超窗重记）；go test smartselect+outboundgroup 全过，vet 三包通过。部署验证见下。

### lingxi-20261221p（2026-12-21，决策日志 + 网络质量门控 + 临时避让）
- 三项全通用、收敛 smartselect 层（新文件 component/smartselect/p.go + smart.go/route 钩子），零协议层修改。①决策日志环 256，reason 七枚举，GET /smartselect/decisions?limit=100 倒序不落盘，相同决策 10s 去重（实测 faster_peer 每连接触发会刷环）。②网络门控：10s 跨组 >=3 不同节点入口拨号失败（remote error 剔除、同节点重复不计）冻结 30s，期间不累 failures/consecFails、不新冷却、不删 pin、不慢 pin 释放、Record 判定 false；任意拨号成功或到期恢复；metrics networkUnstable。③临时避让内存集合 group+node/全局，filterProxies/LessCandidate/FasterPeer/ExplorePick 跳过、全组兜底放行，GET/POST/DELETE /smartselect/avoid，metrics avoided。
- 验证：新增单测 TestPVersionDecisionsGateAvoid（2 节点不触发/3 节点跨组触发且触发者不冷却/冻结期不累失败不冷却慢 pin 不释放/成功与到期恢复/同节点重复与 remote error 不触发；决策顺序字段与环封顶 256；避让 group/全局作用域、LessCandidate 避让垫底且全避让可排序兜底、ExplorePick 跳避让、删除/清空）；go test ./component/smartselect/... 全过，vet 三包通过。部署 core/clash_meta 重启，/version=lingxi-20261221p（-v 含 smart），decisions 实测有 faster_peer 记录、avoid POST/GET/DELETE 往返正常且已清、metrics networkUnstable=false/avoided 字段在，chatgpt 200、gstatic 204，kick 关，机上无备份/tmp 残留。


### lingxi-20261221o（2026-12-21，burst 窗口上限）
- 问题（n 版 2047 条实测）：空闲长连接（Telegram/WebSocket/HTTP2 keep-alive）挂着慢慢滴满 512KB，把空闲时长记成 burstMs——洛杉矶抗抖 1245381ms（20.7 分钟）、三毛香港-2 39003ms、新加坡-2 27513ms、日本-1 24838ms。凑满 3 条即误判拉流极慢吃满 300ms 惩罚。
- 改法（100% 通用）：`BurstWindowMs=10000`。①burstConn/burstPacketConn.observe 超过 10s 未跨 512KB 置哨兵 -1 放弃采样，ReaderReplaceable 立刻 true 剥离 wrapper 恢复 splice 快路径（顺带修同毫秒跨阈值 stamp=0 剥不掉）；②Record 仅 `0<BurstMs<=10000` 写 burst 样本；③loadState 过滤 >10000ms 历史脏样本。
- 验证：新增单测 TestOVersionBurstWindow（慢滴/哨兵/超窗不采样、窗口边缘采样、脏 state 加载过滤）+ TestBurstConnWindowAbandon（TCP/UDP 超窗哨兵可剥离、正常突发正常打戳）；`go test ./component/smartselect/... ./adapter/outboundgroup/...` 全过，vet 三包通过。部署 core/clash_meta 重启，`/version`=`lingxi-20261221o`（-v 含 smart），metrics 脏 burst 已清（31 节点仅 4 个有样本、中位最高 2707ms），chatgpt 200、gstatic 204，kick 关，机上无备份/tmp 残留。

### lingxi-20261221n（2026-12-21，内核改名灵犀）
- 用户定名「灵犀」，版本串由 `alpha-smartselect-20261221n` 改为 `lingxi-20261221n`（ldflags 注入 constant.Version），后续版本沿用 `lingxi-日期+字母`。纯改名，不改任何逻辑；包名 smartselect、API 路径 /smartselect/*、配置键 smartselect-* 保留不变。注意：OpenClash Smart 模式启动时校验 `$CLASH -v | grep smart`，版本串不含 smart 会误判未装 Smart 内核并自动下载官方版覆盖——编译时须同时 ldflags 注入 `constant.BuildTime=smart` 让 `-v` 输出含 smart（/version 仍为 lingxi 串），首装即踩此坑被官方 alpha-smart 覆盖、补注入后恢复。
- 验证：重编部署 core/clash_meta 重启，`/version`=`lingxi-20261221n`，metrics 正常 kick 关，chatgpt 200、gstatic 204，机上无备份/tmp 残留。

### alpha-smartselect-20261221n（2026-12-21，对齐 Surge Smart 3.0 三项通用能力）
- ①首 512KB 突发耗时：smart.go 新增 burstConn/burstPacketConn 钩子（零协议层改动），atomic 累计下行、首次跨 512KB CAS 记 burstMs，跨过后 wrapper 可被 copy 引擎剥离恢复 splice；Record 只收下载>=512KB 且未失败的样本，每节点中位数进 AdjustWeight：惩罚=min(burstMed-首字节中位, 1200)*0.25，上限 300ms 有效延迟——BurstMs 含首字节等待，只罚增量传输不双罚（100ms 首字节/2s 突发罚 300ms，100/300ms 罚 50ms）；metrics 新增 burstMedianMs/burstSamples，样本随 state 持久化。边播边下长尾不跨阈值天然不采样。
- ②预连接空关中性：已建立连接 0 上/0 下关闭（闭包回调标记 Preconnect，拨号失败不标记）Record 直接中性返回，不计连接/成功/失败、不进样本与审计 ring，AdjustWeight Neutral 原样返回 BaseWeight；非失败 0/0 同样中性，拨号失败 0/0 仍真失败进冷却。
- ③生态域名合并+并发对齐：EcosystemOf 按可注册域名归 Google（google.*/gstatic/googleapis/recaptcha/youtube/googlevideo）、Microsoft（microsoft/microsoftonline/live/outlook/office/sharepoint）、OpenAI（chatgpt/openai/oaistatic/oaiusercontent），eco 键排 SiteKeys 首位、站点加分权重 0.85，页面/媒体/认证同 pin；google.evil.example 等仿冒不匹配。AlignPick：新站点首选记 500ms 固定窗口（命中不延长），窗口内同站/同生态并发连接对齐同一出口，冷却节点不对齐。
- 验证：新增单测 TestNVersionSurgeAlign（突发权重差、未跨阈值/失败不采样、预连接中性且拨号失败仍冷却、生态匹配与仿冒拒绝、eco 加分、并发对齐）；k 版站点键单测改用非生态域名。`go test ./component/smartselect/...` 全过，vet 三包通过。部署 core/clash_meta 重启，`/version`=`alpha-smartselect-20261221n`，经代理 4 次 2MB 下载事件 burstMs 271~368ms、metrics 该节点 burstMedianMs=321/burstSamples=4，chatgpt 200、gstatic 204，kick 关，机上无备份/tmp 残留。

### alpha-smartselect-20261221m（2026-12-21，慢 pin 释放 + epsilon-greedy 轻探索）
- 问题（l 版 2 小时实测，1649 条零失败）：旧赢家黏性过强。硅谷 HY2 真实首字节 434~436ms 吃 2196+ 条，Reality备 167ms 仅 18 条；洛杉矶 Reality 590ms 黏住 api.telegram.org 327 条，新节点 Portland HY2 探针 157ms 两小时 0 条；三毛凤凰城 272ms/抖动 153ms 93 条 vs 日本-4 95ms、新加坡-2 80ms。根因：adoptUnwrapWinner 每拨号重钉赢家、探针延迟≠真实首字节（硅谷 HY2 探针快真实慢）、新节点无样本无权重永不入选。
- 改法（最小侵入，smartselect 包 + smart.go 两处钩子）：①`NoteSlowPin`：成功记录后若本节点中位（>=5 样本）劣于同组最佳已采样 peer（>=3 样本、未冷却）超过相对阈值 max(组容差, peer 中位 50%) 持续 5 次（通用相对指标，严禁针对特定节点/地区/协议硬编码），释放 unwrap pin + 清该节点站点记忆，每节点 10 分钟至多一次；②`FasterPeer`：selectProxies 选路时同条件快 peer 直接前置（光释放 pin 不够，存量权重仍把慢赢家排第一）；③`ExplorePick`：低样本（<3 成功）且探针已知、比现任真实中位（无中位时比现任探针）低超过同一相对阈值的节点，每组每 3 分钟至多 1 条真实连接探索；探索失败走正常硬冷却，已采样且慢的节点停止探索。kick 仍默认关，订阅/分流未动。
- 验证：新增单测 `TestMVersionSlowPinAndExplore`（通用节点名 node-a/b/c：FasterPeer 前置、5 次持续才释放、10 分钟冷却挡二次释放、探索命中且限频、快现任不探索、140 vs 80 容差内相对差不触发、采样慢节点停探索）；`go test ./component/smartselect/...` 全过，vet 三包通过。部署 core/clash_meta 重启，`/version`=`alpha-smartselect-20261221m`，metrics 正常 kick 关，chatgpt 200、gstatic 204，机上无备份/tmp 残留。流量倾斜判据：晚高峰看硅谷 Reality备/抗抖、三毛日本-4/新加坡-2 连接占比是否上升，Portland 是否从 0 条开始有样本，及有无乒乓（同组赢家频繁互换）。

### alpha-smartselect-20261221l（2026-12-21，smart.go 钩子两条修复）
- 逐条核实属实。①高危：`recordConnectionStats` 给 `AdjustWeight` 传原始 `Failed: err != nil`、`DeleteUnwrapResult` 也以原始 err 为准，normalClose（dl>0 且 ws closed 1000/EOF）与 remoteTarget 虽在 Record 内过滤，权重仍被砍到 0.05、健康 pin 仍被误删。改 `Record()` 返回真实节点故障 bool（过滤后），AdjustWeight 的 Failed 与删 pin 都以返回值为准；disabled 时返回原始 Failed 保持上游行为。Record 唯一外部调用方即此钩子。②隐患：`watchStall` 仅 `StallKick(up,down)=up>0 && down==0`（零首字节停滞）才踢，已有下行的 Keep-Alive/HTTP2/WS 长连接空闲不误杀；kick 仍默认关。
- 验证：新增单测 `TestLVersionFixes`（normalClose/remote error 判定 false 且权重不砍、无冷却；真拨号失败判定 true 权重 ≤0.05；disabled 透传；StallKick down>0 不踢、down==0 踢）；`go test ./component/smartselect/...` 全过，vet 三包通过。部署 core/clash_meta 重启，`/version`=`alpha-smartselect-20261221l`，metrics 正常 kick 关，chatgpt 200、gstatic 204，机上无备份/tmp 残留。

### alpha-smartselect-20261221k（2026-12-21，五条审查修复）
- 逐条对照源码核实全部属实。①衰减失败率接入选路：`AdjustWeight` 持锁 `decayLocked`，connections>=3 时取 max(上游 TCP 重传 LossRate, 衰减真实失败率) 进 lossPenalty（重叠不双罚，remote error/ws 正常关闭已在 Record 过滤）。②sites 补 `DownloadBytes>0`；同节点 score 改 EMA（0.7 旧+0.3 新），单次极值不再锁死 1 小时、持续变慢可被更快节点接管。③站点三级权重按 key 前缀 host 1.0/suffix 0.7/asn 0.5，不再按下标（2 段域名 asn 曾错得 0.7）。④延迟区分度：Exp 尺度 1500→800、factor 占比 0.3→0.4；演算 168 vs 425ms 权重差 0.042→0.089、80 vs 232ms 0.027→0.063，快节点能跑赢 BaseWeight 惯性，上游 EMA+站点加分保留防乒乓。⑤`hub/executor.Shutdown()` 加 1 行 `smartselect.Flush()` 优雅退出落盘（包外最小钩子）；Record/NoteFailure 新增节点超 nodeCap 同步 prune。
- 验证：新增单测 `TestKVersionFixes` 覆盖五条（50% 衰减失败率压权重、<3 连接不罚、0 字节不写 sites、EMA 衰减后快节点接管、asn 前缀 0.5、两组延迟差达标、nodes 封顶）；`go test ./component/smartselect/...` 全过，vet 三包通过。部署 core/clash_meta 重启，`/version`=`alpha-smartselect-20261221k`，metrics 正常 kick 关，chatgpt 200、gstatic 204，机上无备份/tmp 残留。

### 已重装（2026-12-21 09:28，用户决定再优化一周观察）
- 用户令把魔改内核装回去再优化一周。j 版 `alpha-smartselect-20261220j` 重新装入 `core/clash_meta`（本地 Go 1.26 重编验证版本串，部署包经文件存储中转、路由器 wget 拉取，机上无备份残留），Smart 覆写重开：smart_enable=1、core_type=Smart、auto_smart_switch=1（url-test 组转 smart 的开关，此前即为开）、LightGBM 关、数据收集关、容差 100、ASN 优先关。订阅、分流未改，踢断仍关。
- 验证：`/version`=`alpha-smartselect-20261220j`，9 个自动组为 Smart 类型，`/smartselect/metrics` 有真实连接数据（kick 关），经代理 chatgpt 200、gstatic 204。观察 cron `smartselect-kernel-watch` 恢复每 6 小时，无异常静默。

### 已下机（2026-12-20 22:35，用户决定暂停、待继续研究）
- 用户评估魔改内核还有很长的路要研究，令把 OpenClash 里的魔改内核删掉。已用 OpenClash 自带 `openclash_core.sh Smart` 下载官方 Smart 内核替换 `core/clash_meta`（脚本先下载、gzip 校验、解压到临时文件并 `-v` 验证后才替换），删除 `/etc/openclash/smartselect_state.json`，重启 OpenClash。订阅、分流、策略组未改动，Smart 覆写保持开。
- 验证：`/version`=`alpha-smart-gdaf3ad0`（官方版），`/smartselect/metrics`=404（魔改 API 已消失），9 个自动组仍为 Smart 类型，经代理 chatgpt 200、gstatic 204，`core/` 只有官方 `clash_meta`、无魔改残留。仓库与源码保留，待研究成熟再上机。

### alpha-smartselect-20261220j（2026-12-20，失败衰减 + 状态封顶）
- 问题 1：失败计数不衰减，香港自动中午 13:01 旧失败（02 SaaS备 47.7%）晚高峰仍挂着，持久化后跨重启旧账永不消。改法：connections/failures 改衰减计数，failures 半衰期 6h、connections 半衰期 24h（失败忘得更快，闲置节点失败率才真降；新事件先衰减旧账再全额计数），Record/NoteFailure/Metrics/落盘时应用，加载 state 时按 lastSeen 距今先衰减；connections/failures 随 state 持久化。硬冷却与 consecFails 语义不变、不衰减。
- 问题 2：状态文件 133.5KB，sites 788 条占 108.1KB（81%）。改法：siteCap 4096→500，超限按 lastSeen LRU 淘汰最旧 + 超期（>6h）清理，Record/落盘/加载都执行；nodes 上限 256 LRU，内存样本封顶 64、持久化样本每节点封顶 32。
- 验证：新增单测 `TestFailureDecayAndCaps`（12h 前 100 连接 50 失败衰减为 failures≈12.5、connections≈70.7、失败率下降，新失败全额 +1 且硬冷却仍在；sites 600→500 淘汰最旧保留最新；样本封顶）；`go test ./component/smartselect/...` 全过，vet 两包通过。部署：j 版装 `core/clash_meta` 重启（机上无旧备份，回滚靠仓库重编），`/version`=`alpha-smartselect-20261220j`，chatgpt 200、gstatic 204，metrics 正常 kick 关；state 文件一次落盘后 131.5KB→87.1KB（sites 封顶 500 生效）。

### alpha-smartselect-20261220i（2026-12-20，状态持久化）
- 问题：重启 OpenClash/软路由后 smartselect 聚合清零，冷启动重新积累样本与站点记忆，期间选节点只能靠探针。
- 改法：仅 `component/smartselect/` 新增 `persist.go` 并在 `Configure/Record/NoteFailure/RecordKick` 挂钩子，不改协议层。状态文件 `constant.Path.Resolve("smartselect_state.json")`；精简 JSON 存 nodes（firstByte 样本/peakDownMbps/peakAt/successes/lastSeen/未过期 cooldownUntil/consecFails）与 sites（6h 内三级记忆），不存 ring/kicks。首次 Configure 且 enabled 时 sync.Once 加载，丢弃 >24h 节点、>6h 站点、已过期冷却，文件缺失/解析失败静默。变更置 dirty，后台 5 分钟原子落盘（.tmp+os.Rename），暴露 Flush() 与开关/路径注入。
- 验证：新增单测 `TestPersistRoundTripAndExpiry`（t.TempDir()：Record+Flush→Reset→Load 后 HasSuccess/FirstByteMedMs/站点记忆加分/未过期冷却恢复，>24h 节点丢弃，缺失文件静默）；`go test ./component/smartselect/...` 全过，vet 两包通过。部署：备份 h 版 `clash_meta.bak-smartselect-h`，i 版装 `core/clash_meta` 重启，`/version`=`alpha-smartselect-20261220i`，chatgpt 200、gstatic 204；约 5 分钟后 `/etc/openclash/smartselect_state.json` 生成（13.5KB）；再次重启 OpenClash 后 metrics 立即带历史样本（节点 connections=0 但 firstByteMedianMs/peakDownMbps/lastSeen 已恢复，如三毛日本-4 中位 68.5ms、峰值 473Mbps），非空冷启动实锤。

### alpha-smartselect-20261220h（2026-12-20，0 字节下载首字节样本根治）
- 问题：g 版验收通过（remote error 已完全中性），但 02/04｜硅谷 Reality 仍有一条 ttfb≈5157ms。原始事件 `dl=0 dur=5165ms ttfb=5165ms fail=false err=""`：VLESS Reality 遇死 IP 远端直接发 0 字节 EOF，上游把等 EOF 的 5.1 秒记成了 firstByteMs，`Record()` 无条件写入首字节样本拖歪冷节点权重。
- 改法：仅 `component/smartselect/smartselect.go` 1 行——写入首字节样本改为 `if e.FirstByteMs > 0 && e.DownloadBytes > 0`，0 字节下载绝不计入 firstByte 延迟样本。
- 验证：新增单测 `TestZeroDownloadFirstByteNotSampled`（FirstByteMs=5165、DownloadBytes=0 不写入 FirstByteMedMs、样本数不变）；`go test ./component/smartselect/...` 全过，vet 两包通过。部署：备份 g 版 `clash_meta.bak-smartselect-g`，h 版装 `core/clash_meta` 重启，`/version`=`alpha-smartselect-20261220h`，metrics 正常 kick 关，chatgpt 200、gstatic 204。

### alpha-smartselect-20261220g（2026-12-20，remote error 中性化补漏）
- 问题：f 版 `Record()` 的 `else if !e.Stalled` 漏了 `&& !remoteTarget`，远端目标错误仍误走 `successes++` 并清零已有 `cooldownUntil`，且把目标超时首字节（如 5144ms）写进 `firstByte` 中位数样本拖歪冷节点权重。线上证据：硅谷 Reality/Reality备 各一条首字节 5144/5147ms、dl=0 的 remote error 记录进了统计。
- 改法：仅 `component/smartselect/smartselect.go`——`Record()` 将事件写入 ring 之后若 `remoteTarget` 直接 return，绝对中性：保留事件审计，不增 connections/failures/successes、不清冷却、不写 firstByte/throughput/sites。第 2 条（remote error 同连接重试）与第 3 条（三毛 pin）核对后不改。
- 验证：新增单测 `TestRemoteTargetErrorNeutralInCooldown`（冷却中节点收到 Failed+FirstByteMs=5144 remote error 后 InCooldown 仍 true、Failures/Successes/Connections/FirstByteMedMs 不变、Events() 可审计）；`go test ./component/smartselect/...` 全过，vet 两包通过。部署：备份 f 版 `clash_meta.bak-smartselect-f`，g 版装 `core/clash_meta` 重启，`/version`=`alpha-smartselect-20261220g`，metrics 正常 kick 关，chatgpt 200、gstatic 204。

### alpha-smartselect-20261220f（2026-12-20，远端目标死 IP 误判节点故障修复）
- 问题：远端代理回报的目标站错误 `remote error:` 被误判为代理节点故障，连坐硬冷却。线上证据：03:17:41 硅谷自动 01｜硅谷 HY2 访问 174.132.167.252:443 报 `remote error: open connection to ... i/o timeout` 被踢进 5 分钟硬冷却，21 秒后 00｜硅谷 抗抖FEC 访问同一目标报完全相同错误，证明节点正常、目标不可达。
- 改法：`component/smartselect/smartselect.go` 新增 `IsRemoteTargetError`/`NoteDialError` 分类——`remote error:` 及远端回报的 rejected/host unreachable/no route to host/connection refused 属目标站问题，同步路径（`smart.go` 两处拨号失败钩子改传 err）不进硬冷却，`Record()` 不累计节点故障率、不删站点 pin、也不算成功（不清除已有冷却）；同连接重试保留（防该节点出口被目标单独拉黑）。代理入口自身拨号失败（`connect error: dial tcp <vps>:... i/o timeout`、TLS 握手失败）保持 5 分钟硬冷却+全路径排除+删 pin 不变。
- 验证：
  - 单测新增 `TestRemoteTargetErrorNotNodeFailure`：remote error 同步/Record 均不冷却、不抬 Failures；入口拨号超时仍立即 InCooldown；`go test ./component/smartselect/...` 全过，`go vet ./component/smartselect/... ./adapter/outboundgroup/...` 通过。
  - 部署：路由器备份 e 版 `clash_meta.bak-smartselect-e`，f 版装 `core/clash_meta` 重启 OpenClash，`/version`=`alpha-smartselect-20261220f`，metrics enabled、kick 关、lossPenaltyMs=12.8，chatgpt 200、gstatic 204。

### alpha-smartselect-20261220e（2026-12-20，WS 正常关闭误判 + 冷启动锁死修复）
- 问题 1：`ws closed: 1000` 正常关闭被误判失败。线上证据：香港自动 05｜香港 SaaS googlevideo 连接 dl=4986、峰值 429.6 Mbps 却 fail=true，失败率被拉到 15.4%。改法仅 `component/smartselect/smartselect.go`：`Record()` 开头若 `Failed && DownloadBytes>0` 且错误含正常关闭（ws closed: 1000/1001、EOF、use of closed network connection、context canceled，忽略大小写）置 `Failed=false`，不记失败、不冷却、不删站点 pin。
- 问题 2：新 Smart 组三毛-自动冷启动锁死配置第 1 个慢节点（33 节点含 60~80ms 亚太专线，连接全锁美国凤凰城 ttfb≈194ms）。根因：排序 proven 绝对优先于探针延迟 + pin 首选不重排。改法：候选排序抽到 `smartselect.LessCandidate`，探针延迟已知且差超过容差时低延迟优先探索，容差内/延迟未知仍 proven 优先（保留 b 版防死节点）；`smart.go` 冷/pin 路径（无权重）对优选集按此重排，权重路径不动；硬冷却/全路径排除/同连接重试不变。
- 验证：
  - 单测 `go test ./component/smartselect/...` 全过（新增 `TestNormalCloseNotFailure`：dl=4986 ws closed:1000 不计失败不冷却、dl=0 i/o timeout 仍失败冷却；`TestColdStartExploresFasterNode`：慢200 proven 排第1 + 快60 排第2 + 死节点冷却排第3，排序后快节点第一、死节点垫底，容差内 proven 优先、未知延迟不胜 proven）；`go vet ./component/smartselect/... ./adapter/outboundgroup/...` 通过。
  - 部署：路由器备份 d 版 `clash_meta.bak-smartselect-d`，e 版装 `core/clash_meta` 重启 OpenClash，`/version` 返回 `alpha-smartselect-20261220e`；chatgpt 200、gstatic 204。
  - 线上探索实测：三毛-自动探针凤凰城 173ms vs 日本-4 60ms（差 113 > 容差 100），触发 YouTube 连接后 metrics 显示三毛-自动走 `[三毛] 2x专线-日本-4 (IPv6)` 3 条、首字节中位 64ms、零失败，不再锁死凤凰城（其仅剩重启初期探针未就绪时 1 条）。
  - 问题 1 线上：重启后计数清零，暂无 ws closed 新样本（events 中 ws closed 0 条）；以单测回归为准，待真实视频流量复核 05｜香港 SaaS 失败率。

### alpha-smartselect-20261220d（2026-12-20，修复 Stall 误杀冷却与站点记忆跨组隔离）
- 收紧 `Record()` 的 `Stalled` 启发式判定：仅当非 UDP、有明确域名、已上传但 `DownloadBytes == 0 && FirstByteMs == 0` 且持续超过停滞阈值时才记为停滞；不再误伤 OCSP / HTTP 304 等正常 Keep-Alive 小包响应（如线上观测到的 `ocsp.digicert.com` `dl=756B`、`ctldl.windowsupdate.com` `dl=404B`）与无域名 UDP 保活。
- 停滞冷却改为连续 2 次真实 0 字节停滞才触发 5 分钟硬冷却，且每累计 10 次成功连接衰减 1 次历史 `stalls`，消除单次偶发误杀与永久 `-0.05` 扣分。
- 站点记忆 `sites` 按 `group` 隔离（`siteMapKey(group, sk)`），避免 `香港自动` / `硅谷自动` / `自动选择` 对同一域名、后缀或 ASN 互相覆盖 pin。
- 改动面：仅改 `component/smartselect/smartselect.go`、`component/smartselect/smartselect_test.go` 与本文件，零改动协议 outbound 与 `smart.go`。
- 验证：
  - 单测：`go test -v ./component/smartselect/...` 8/8 PASS（新增 `TestStallFalsePositiveAndDecay`、`TestSiteMemoryGroupIsolation`），`go vet ./component/smartselect/...` 通过；
  - 编译与校验：`CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOAMD64=v1 go build -tags with_gvisor` 产出 `clash_meta`（63.5 MB），路由器 `clash_meta -t` 配置测试通过（1485ms）；
  - 线上实测：`/version` 返回 `alpha-smartselect-20261220d`；经 OpenClash 代理实测 `gstatic_204=204`（0.82s）、`youtube=200`（1.95s）、`chatgpt=200`（0.65s）；`/smartselect/metrics` 显示 `enabled=true, retryEnabled=true, kickEnabled=false, failures=0, stalls=0`（`硅谷自动 -> 01｜硅谷 HY2` 162ms / 47.45 Mbps）。

### alpha-smartselect-20261220c（2026-12-20，Surge 机制补齐）
- 优选集+同连接失败重试：pin 列表补位到前 3 优选集，首选拨号失败同连接内换下一个重试（最多 2 次，UDP 只重试 1 次防重复 NAT 映射），开关 `smartselect-retry` 默认开。
- 丢包惩罚可配：`smartselect-loss-penalty-ms`，默认仍 12.8ms/1%（不擅自改），可调到 Surge 的 50。
- 站点记忆细化：域名后缀 + ASN 三级记忆，失败三级 pin 全删。
- pin 漏删根因（07:29 一条 8443 timeout 漏网）：pin 候选列表只有 1 个节点且不补位，拨号失败后同连接无节点可重试、用户直接吃超时，删 pin 只惠及下一次连接；c 版补位优选集 + 失败即删 pin 后同连接重试解决。
- 验证：单测新增重试计数/丢包可配/后缀+ASN 记忆与失败删 pin 回归；本地死+活 smart 组实测首请求死节点失败后同连接重试活节点 200，5 次全 200，metrics retries=1、retrySuccess=1。

### alpha-smartselect-20261220b（2026-12-20 03:11，已被 c 版取代）
- 修复 a 版冷启动选中死节点（硅谷 Reality 8443 入口）致 AI 组掉线。
- 根因：冷启动无统计按配置顺序选、失败惩罚太轻压不住可用线、站点 pin 绕过权重过滤且失败不掉 pin。
- 改动：拨号失败同步硬冷却（5 分钟起、翻倍至 30 分钟、成功清零）、冷却权重硬地板 0.05 + 全路径排除、失败删 pin、冷启动优先有成功记录者。
- 验证：本地死+活 smart 组实测死节点失败 1 次即冷却、5 次请求全走活节点；路由器 AI 组走硅谷 HY2 零失败，chatgpt.com 200、gstatic 204，无新 8443 timeout。

### alpha-smartselect-20261220（2026-12-20 01:46，a 版，已被 b 版取代）
- 首版：遥测 API、智选评分进权重、踢断开关与审计。
- 修复上游 Alpha 一处编译错误（BuildWebsocketHandshakeState 少传参，1 行）。
- 验证：单测 3/3、vet 通过、最小配置代理 5 次 200、停滞踢断实测 5 秒触发。
- 已知问题：冷启动选死节点（b 版已修）。
