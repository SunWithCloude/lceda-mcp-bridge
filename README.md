# LCEDA MCP Bridge

让 Claude Code（或任何 MCP 客户端）直接操控 **嘉立创 EDA Pro**：类型化工具覆盖原理图绘制 / 器件放置 / 连线 / 工程管理，以及 PCB 布局与自动布线验证。

```
┌──────────────┐  MCP(stdio)   ┌─────────────────┐  WebSocket   ┌────────────────┐
│  Claude Code │ ◄───────────► │  Bridge Server   │ ◄──────────► │ EDA 扩展        │
│  (MCP client)│   自动拉起     │  (Node.js)       │  127.0.0.1   │ (EasyEDA Pro)  │
└──────────────┘               └─────────────────┘  :49620      └────────────────┘
```

## 特性

- **20 个 MCP 工具**：原理图全流程（搜器件 → 放置 → 读引脚 → 连线 → 电源符号 → 网表验证 → 渲染出图）+ PCB（读封装/焊盘/网络/鼠线、布局 modify、官方自动布局、自动布线）
- **类型化工具优先**：所有常用操作都有带 zod schema 的专用工具；`eda_run` 裸 eval 仅作兜底
- **执行幂等**：journal 按 requestId 去重（TTL 10 min / 256 条），断线重连补发同 UUID 不会双执行
- **会话无缝**：stdin 关闭后 Bridge 存活 5 分钟（扩展连接不断），新会话自动接管同一端口
- **固定端口安全设计**：废除端口扫描协商，固定绑定 49620；占用冲突显性报错退出（exit 3）而非静默换端口——把本机进程冒充从「静默 MITM」降级为「显性 DoS」
- **握手不泄密**：WS handshake 不下发 token；无鉴权连接不得顶替在线窗口；结果回填校验窗口归属
- **常驻 CLI**：`cli.mjs` 提供全部操作的参数化命令行（status/wait/call/run/move/des/wire/flag/render/nets），bash 可直接编排

## 仓库结构

```
extension/     EDA 扩展（TypeScript → esbuild → .eext）
server/        Bridge MCP 服务器（单文件 index.mjs）+ CLI + 测试
docs/          中文使用文档
```

## 快速开始

### 1. 安装 EDA 扩展

嘉立创 EDA Pro（桌面客户端 ≥ 4.1.79）→ 扩展管理器 → 导入 `.eext`：

```bash
cd extension
npm install
npm run build        # 产物：build/dist/eda-mcp-bridge_v<version>.eext
```

扩展需要开启「允许外部交互」权限（扩展管理器 → 配置）。

### 2. 配置 MCP

```bash
claude mcp add easyeda -- node <repo>/server/index.mjs
```

之后打开 EDA Pro → 打开 Claude Code 会话，扩展会在 30 秒内自动连入。

### 3.（可选）CLI 直连

```bash
cd server
npm install
node cli.mjs status                          # Bridge/扩展状态
node cli.mjs nets                            # 网表普查
node cli.mjs run "return 42"                 # EDA 内执行任意 JS
```

## 工具速查

| 类别 | 工具 |
|---|---|
| 只读 | `eda_status` `eda_get_current_document` `eda_get_project_info` `eda_list_schematic_components` `eda_wire_nets` `eda_get_device_pins` |
| 工程与图页 | `eda_create_project` `eda_open_project` `eda_list_schematic_pages` `eda_open_schematic_page` |
| 器件库 | `eda_search_devices` `eda_place_device` |
| 原理图绘制 | `eda_draw_wire` `eda_place_netflag` `eda_delete_wire` `eda_delete_netflag` `eda_move_device` `eda_modify_designator` |
| 验证 | `eda_render_page`（返回图片内容，Claude 可直接目检） |
| PCB | `eda_tool`（PCB 读取经 eda_run 侦察，见下） |
| 兜底 | `eda_run`（EDA 内任意 JS，120s 看门狗）`eda_select_window` `eda_read_result` |

## 测试

```bash
cd server
npm install
node test-smoke.mjs    # 模拟端到端 26 项：鉴权/幂等/接管/安全回归
node test-real.mjs     # 真机端到端 13 项（需 EDA 运行中，按本机环境改工程 uuid）
```

## 已知限制（如实告知）

- **网表导入 PCB 无 API**：嘉立创官方 SourceBoard 类是占位实现（NOT_IMPLEMENTED），原理图 → PCB 需在 EDA 界面手动点「转 PCB」，之后 AI 可接手布局与布线验证
- **token 鉴权的版本边界**：EDA 4.1.128+ 将扩展文件读取白名单化为仅自身目录，token 鉴权在此版本段平台层面不可用，扩展自动走回环扫描兜底（`trusted=false`，功能不受影响）；旧版客户端（≤4.1.93）token 鉴权正常
- **PCB 无 2D 渲染 API**：视觉验证用几何数据（焊盘坐标/鼠线长度）代替
- `sch_PrimitiveComponent.delete`（普通器件）在 4.1.128 挂死——PCB 侧 polyline/netflag 删除正常
- 坐标单位陷阱：API 层 mil、引擎日志层 = API×100、`pcb_PrimitivePolyline.create` 的 polygon 参数 = 0.75mil/单位（详见 `docs/USAGE.zh.md` 与本文后续维护记录）

## 安全说明

- Bridge 仅绑定 `127.0.0.1`；HTTP API 只认 `x-bridge-token` header（timing-safe 比较）
- WS `maxPayload` 4 MiB；端口文件原子写入；无鉴权连接不参与请求分发与结果回填
- 详细威胁模型与残余风险见 `docs/USAGE.zh.md`「已知限制」

## License

Apache-2.0（桥接代码）。EDA 扩展构建脚本改写自 [easyeda/pro-api-sdk](https://github.com/easyeda/pro-api-sdk)（Apache-2.0），见 `NOTICE`。
