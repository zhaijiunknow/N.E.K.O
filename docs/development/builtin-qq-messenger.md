# 内置 QQ 官方平台

## 使用入口

喵能力面板：`http://127.0.0.1:48916/ui/`。

- **适配器 → 平台适配器**：`/ui/adapters`，统一的平台卡片目录，与 MCP 适配器平级。目录来自后端平台注册表；专属配置页在 `platformAdapterCatalog.ts` 注册，未来平台继续添加同级卡片，不增加侧栏项，也不另分“扩展适配器”。目前只有已实现的 QQ 官方平台，不放假入口。
- **平台适配器 → QQ 官方平台**：`/ui/adapters/qq-official`，连接配置提供扫码登录和手动配置，启动/停止连接与消息统计均在此子页。不再设置 QQ 会话授权页面或接入步骤指南。

## 首次启用

1. 部署代码和前端构建产物后重启 NEKO，让 agent 服务加载新 API；仅刷新页面不会更新 Python 进程。
2. 确认喵能力总开关已开启，猫娘人设和模型已配置。
3. 在 QQ 子页生成登录二维码，使用手机 QQ 扫码确认机器人绑定。后端获得 AppID / AppSecret 并保存生产环境配置，随即自动发起连接，无需再点连接按钮。也可以切换手动配置；沙箱凭据使用手动方式。
4. 群主按 QQ 平台流程添加机器人，在群中 @ 机器人发送文本。官方群消息经本体连接接收后自动建立群聊准入，无需再在 NEKO 手动批准；默认仅被点名时回复。

官方群聊准入仅适用于本体连接的可信入口，不从消息内容或插件传入的标志推导。已有本地禁用策略不会被自动开启。非主人私聊沿用本体既有访问策略，可在本体通用会话管理中处理；群聊准入不自动授权私聊。QQ 官方 OpenID 与普通 QQ 号不是同一身份命名空间，扫码流程自动将本次扫码账号绑定为私聊主人，不提供关闭选项。

## 扫码协议与边界

协议依据腾讯官方 `tencent-connect/openclaw-qqbot` 的 `src/setup/login.ts` 及其依赖 `@tencent-connect/qqbot-connector` 1.2.0 的接口定义核对（2026-12-06）；本体使用 Python 实现协议互通，不安装或执行下载源码。

- 后端向固定的 `https://q.qq.com/lite/create_bind_task` 提交一次性 32 字节随机密钥，再以官方绑定地址生成二维码；这不是个人 QQ 登录。
- `poll_bind_result` 的返回值通过 AES-256-GCM 解密并校验后保存。浏览器仅收到二维码、状态、AppID 与脱敏配置，不收到密钥或 AppSecret；扫码用户 OpenID 仅用于本次扫码账号的私聊主人绑定，不扩展为群聊主人权限。
- 每次轮询至少间隔 2 秒，网络超时 10 秒；本地会话上限 5 分钟，也遵守官方提前过期。刷新二维码、取消、手动保存配置、启动连接或关闭宿主都会废弃旧扫码会话。离开子页时发送取消请求；直接关闭浏览器时最迟按本地有效期失效。
- 保存时复用配置版本校验，冲突不会覆盖较新配置。扫码成功在同一锁内保存凭据并自动启动连接；若总开关关闭、已有平台绑定或网络失败，保留凭据并显示失败状态，可重新连接。服务重启时按“随本体启动自动连接”开关恢复连接（默认关闭）。生产端点网络失败时显示错误，允许切回手动配置，不生成伪二维码。
- 官方接口可变，真实账号扫码与群聊投递仍需人工验收；自动化测试使用模拟官方响应和模拟 QQ 连接。

## 架构与边界

可扩展平台层已按 `platform-adapters.md` 实现：QQ 由宿主平台注册表管理，平台总览、生命周期和可信输入入口不再写死 QQ。**对话执行器仍为现有 Messenger，本体直连迁移尚未完成。**

宿主 `BuiltinQQ` → 现有 `QQOpenPlatformConnection` → 消息标准化 →
`ExternalChannelAdapter` 的鉴权/会话策略/去重 → 现有 Messenger 对话执行器与隔离记忆 →
带租约的 outbox → QQ 回复 → 投递 ACK。

- 内置连接使用保留标识 `@host:qq_official`，平台为 `qq_official`，与第三方 QQ/NapCat 的 `qq` 隔离。
- 不启动第二套聊天引擎，不自动启动其他 QQ 插件，不抢占已有绑定。
- 本版只处理文本消息；图片、语音、文件及主动广播不在本次范围内。
- 扫码成功立即连接，手动配置可手动启动；“随本体启动自动连接”开关默认关闭，开启后在喵能力总开关恢复/启用时尝试连接，未保存凭据不启动。切换该设置不影响当前连接，显式停止不会在页面刷新时自动重连。显式停止会撤销绑定并清退该绑定的待发回复。
- 关闭喵能力总开关后连接任务会退出；已在外部发送过程中的网络请求不能保证撤回。
- 无法确认是否已送达的消息标为 `unknown_delivery`，不盲目重发。

主人私聊现可按需召回已保存的 NEKO 本体记忆，由当前猫娘直接回答，不再另问主会话；群聊与普通私聊仍保持作用域隔离。该能力不等于实时同步桌面聊天历史，也不改变现有记忆写回规则。解绑后既有私密回复受来源标记与 outbox 权限检查保护，详见 `platform-adapters.md` 第五步。

委托能力和提示词管理暂缓；QQ 回复直接沿用现有猫娘人设与宿主指导，不额外加载本次设计的四层提示词。已有 `messenger_prompts.json` 不删除，但不再读取或应用。

## 配置与凭据

文件位于 NEKO 数据根目录的 `nekopower` 子目录：

- `qq_official.json`：AppID、ClientSecret、环境和版本号。

**ClientSecret 目前以明文保存在本机 JSON 中，不是加密凭据库。** 不要提交、分享或公开备份该文件；Windows 使用所在目录继承的访问权限，其他系统写入后设置为 `0600`。配置 API 不回显密钥，页面不回填已保存密钥；留空保留原密钥，更换 AppID 时需提供新密钥。凭据不会加入猫娘提示词。

配置使用原子写入与版本校验，另一页面已保存时返回冲突而不是静默覆盖。控制接口复用 console 的令牌及代理来源校验。

## 验证

在仓库根目录：

```powershell
.venv\Scripts\python.exe -m pytest tests/unit/nekopower/test_builtin_qq.py tests/unit/nekopower/test_qq_qr_login.py tests/unit/nekopower/test_messenger_channel_and_notes.py -q
```

在前端目录：

```powershell
npm exec -- vue-tsc --project tsconfig.app.json --noEmit
npm run build-only
npm exec -- playwright test --config playwright.boot.config.ts src/e2e/builtin-messenger.e2e.ts
```

浏览器测试使用隔离的模拟接口，不连接真实 QQ；端到端桥接测试覆盖官方群聊自动准入后进入猫娘回复流程以及显式禁用不被覆盖、返回原消息锚点、ACK 和重复消息抑制。真实账号仍需要在上述首次启用步骤中验收。

## 持续协作接入状态

当前实现完成的是授权消息与回复投递闭环，不代表官方 QQ 已支持完整的使魔委托、跨入口身份连续性和异步任务回传。架构差距、实施边界与验收条件见同目录 `builtin-qq-architecture-audit.md`。提示词页面不能替代这些宿主能力的接线。

Message IDs are opaque printable ASCII anchors (1-1024 characters), including punctuation such as `!`. Whitespace and control characters are rejected. IDs are preserved verbatim for deduplication and QQ passive replies; actor/chat identity validation remains unchanged. The built-in sender opts into transport exceptions to expose sanitized exception types and numeric API codes. Unknown deliveries are not blindly retried.


## 扫码自动绑定主人

- 扫码绑定主人是固定流程，不提供开关。页面提示使用本人 QQ 扫码及对应私聊主人权限；取消、过期或被替换的二维码不能绑定主人。
- 本机认证的 `qr/start` 接口仅接受配置版本，不再接受 `bind_owner` 字段（旧请求会被拒绝，需刷新页面）；`qr/poll` 不接受用户身份或权限字段。身份仅取自同一官方扫码任务的 `user_openid`，不取首条消息发送者。
- 凭据通过版本校验保存后，先通过现有 MemoryBridge / trust_store 将 `qq_official:<user_openid>` 绑定到本体主人，再自动启动连接；不需要再发送配对码。不会替换已有主人账户，不会为其他私聊或群聊授予主人权限，已有停用策略仍生效。
- 扫码用户身份只在后端任务中短暂使用，不写入机器人凭据文件、不回显页面。绑定写入来源标记为 `user_qq_qr`。
- 只有持久化明确成功才显示“已绑定主人”；缺失/非法身份显示未绑定，明确拒绝显示失败，超时等不确定结果提示到本体身份设置核对。凭据保存及自动连接结果与主人绑定结果分开报告。不确定写入不擅自撤销可能已存在的主人身份。
- 已连接的旧实例需先停止连接，再重新扫码；不会根据历史消息或旧扫码追溯绑定主人。

- QQ 扫码主人通过持久化身份池的 `is_owner_dm` 私聊专用判定识别，不改变平台全局 `actor_scope`，不把群聊 `member_openid` 与私聊 `user_openid` 混为一谈。若账号已与其他非主人账号合并，绑定拒绝，避免连带提权。


## 共享人格迁移状态

外部回复已改用与桌面相同的角色提示词/人格预设解析及公共人格构建，不再使用 Messenger 模板正文定义角色。内置平台默认模型已改为本体 conversation 配置，用户显式会话模型覆盖仍保留；对话执行器和作用域记忆边界仍沿用现有实现，并非已经完成桌面公共生成器与全部记忆的直连。角色暂不可读时停止生成并返回稳定错误码，不替换为默认信使。详见 `platform-adapters.md` 的“已接通的共享人格”。

## 单次生成入口迁移状态

桌面通用客户端路径与平台运行时现已共用 `utils/llm_client/generation.py::GenerationStream`，统一单次流式请求、可选超时/取消和流清理。它只接收显式的作用域上下文，不加载桌面历史；两端的计量归属、工具授权、首块确认与投递仍保留。桌面原生 Gemini/实时语音路径及整轮编排未迁移，主人跨端连续记忆也未完成；这不等于已经移除 Messenger 受限执行器。详见 `platform-adapters.md` 第四步。

## 既有事实写回的扫码主人兼容

原 QQ 插件接入链路已支持主人事实写回；本次原生 QQ 私聊继续复用该后台提取与整理，只补齐扫码身份兼容：扫码绑定的 C2C 主人不必具备全局身份，也能将接收时已验证为主人的本人发言沉淀到本体记忆。绑定前聊天、群聊、普通私聊和猫娘回复不提升为主人事实；原生平台不再写入旧 AI memo。整理和事实模型返回后均复查主人身份，成功分批可断点续传。这是原有后台周期内的事实沉淀，不是即时桌面聊天同步；详见 `platform-adapters.md` 第六步。

平台接入不另行改造通用记忆更新规则。上一轮额外的当前记忆时间传递修复已撤出，原始来源时间元数据仍按原实现保留；延迟写回的当前记忆时序问题留待独立修复。
