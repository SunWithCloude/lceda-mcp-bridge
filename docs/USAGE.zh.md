# EDA MCP Bridge 安装与使用说明

嘉立创EDA专业版 ↔ Claude Code 本机桥接两件套：**EDA 扩展 + 本机 MCP 服务器**。
EDA 侧连接生命周期完全隐形；Claude Code 侧通过标准 MCP 配置自动拉起 Bridge，会话即起、会话即停。

日常使用即：**打开 EDA → 打开 Claude Code → 直接对话**。无中间步骤。

## 组成

```
lceda-mcp-bridge/
├── extension/                 # EDA 扩展（安装到嘉立创EDA专业版）
│   └── build/dist/eda-mcp-bridge_v1.1.0.eext   ← 可安装扩展包
├── server/                    # 本机 Bridge / MCP 服务器（单文件 index.mjs）
│   ├── index.mjs
│   └── package.json           # 安装依赖用
├── docs/USAGE.zh.md           # 本文件
├── LICENSE / NOTICE           # Apache-2.0 + 改写声明（源自 eext-run-api-gateway v1.0.9）
└── server/test-smoke.mjs      # 端到端冒烟测试（模拟扩展与 Claude Code，可复跑）
```

## 一、安装

### 1. 安装 EDA 扩展

1. 打开嘉立创EDA专业版（**桌面客户端**；浏览器端不支持本扩展所需文件系统与 WebSocket API）。
2. 顶部菜单「高级 → 扩展管理器 → 设置」，导入 `extension/build/dist/eda-mcp-bridge_v1.1.0.eext`。
3. **开启外部交互权限**：扩展管理器 → EDA MCP Bridge → 配置 → 勾选「允许外部交互」。
   未开启时扩展无法读写端口文件与建立 WebSocket，会弹提示。
4. 重启 EDA。扩展随启动自动运行（onStartupFinished）。

要求：EDA 客户端 ≥ 3.2（`engines.eda = ^3.2.0`）；文件读取相关 API（`sys_FileSystem`）为
BETA，需较新的客户端版本（3.2.16x+）。若客户端过旧，扩展自动回退到端口扫描模式
（无 token 鉴权，功能可用）。

### 2. 配置 Claude Code

先安装 server 依赖（一次性）：

```bash
cd C:/Users/Administrator/lceda-mcp-bridge/server
npm install
```

然后任选其一：

**全局配置（推荐）**：

```bash
claude mcp add easyeda -- node C:/Users/Administrator/lceda-mcp-bridge/server/index.mjs
```

**项目级 `.mcp.json`（团队共用）**：

```json
{
  "mcpServers": {
    "easyeda": {
      "command": "node",
      "args": ["C:/Users/Administrator/lceda-mcp-bridge/server/index.mjs"]
    }
  }
}
```

## 二、工作原理

1. Claude Code 会话启动时自动拉起 `server/index.mjs`（stdio MCP 进程）。
2. Bridge **固定绑定 49620**（仅绑 127.0.0.1；安全审查决议，扩展 v1.1.4 起同步
   只连此端口），生成随机 token，原子写入端口文件
   `%USERPROFILE%\.easyeda-bridge\port.json`（JSON：`port/pid/token/at/active`）。
   占用冲突处理：绑定失败时轮询等待（接管场景旧实例 ~5s 内让位）；等满 15s
   仍被未知进程占用则**显性报错退出**（exit 3），绝不静默换端口——静默换端口
   会让扩展扫描连上冒充进程。
   安全审查（2026-12-13）后不再写 `Users\Public` 共享镜像——固定公共路径会让
   任意本机低权限进程读到 token（= HTTP API `eda_run` 的钥匙），且 4.1.128
   扩展本就读不到任何端口文件；Bridge 启动时会自动清理历史镜像残留。
3. EDA 扩展启动后优先读端口文件，定向连接该端口并携带 token 注册（Bridge 常量
   时间校验，不一致立即断连）；端口文件不可读时只试固定端口 49620（v1.1.4 起
   不再全范围扫描；无 token 时 Bridge 标记为 `trusted=false`，功能不受影响）。
   无鉴权连接不得顶替仍在线的窗口；handshake 不携带 token（不向匿名连接泄露凭据）。
4. **会话结束（stdin 关闭/SIGTERM）Bridge 不立即退出**：保持 WS 服务与扩展连接
   5 分钟（端口文件标记 `active=false`），扩展连接不中断。期间新会话拉起的 Bridge
   自动**接管**：覆写端口文件（pid=新）→ 旧实例检测到让位释放 49620 → 新实例
   绑定同一端口；扩展掉线重连时重读端口文件，连接无缝切到接管者。
   5 分钟无人接管则自然退出。
5. SIGINT（Ctrl+C，调试场景）仍为立即退出。

## 三、MCP 工具

| 工具 | 用途 |
|---|---|
| `eda_status` | 连接状态、窗口列表（windowId、trusted）、端口、协议版本。**开始操作前先调用** |
| `eda_select_window` | 多窗口时选择目标窗口；单窗口自动选中，无需调用 |
| `eda_tool` | 类型化只读工具：`get_status` / `get_current_document` / `get_project_info` / `list_schematic_components`（当前原理图页器件：位号/类型/封装/坐标）。**优先用这个，不要用 eda_run 做只读查询** |
| `eda_run` | 在 EDA 执行任意 async JS（`eda` 为全局入参），兜底通道。默认 30s 超时，上限 120s |
| `eda_read_result` | 按 requestId 查 Bridge 结果缓存（最近 256 条），用于超时后认领晚到结果 |

## 四、幂等边界（务必阅读，不得误信「不会重复执行」）

扩展端对每个请求维护 journal（按 ID 记录结果，TTL 10 分钟，上限 256 条）：

- **受保护的场景**：WebSocket 断线重连后，Bridge 对未决请求补发**同一 UUID**——
  扩展 journal 命中直接回放已存结果，**不执行**。实测已验证（G2 等效模拟测试通过）。
- **不受保护的场景**：`eda_run` 超时后，你（或 Claude）重新发起请求会产生**新 UUID**，
  journal 无法匹配，**仍会再次执行**。

因此：**超时不代表未执行**。超时返回明确提示「结果未知，勿盲目重试写操作」。
正确做法：先用只读工具（`eda_tool`）确认状态，或用 `eda_read_result` 以原 requestId
认领可能晚到的结果，再决定是否重发。

## 五、已知限制

- **token 鉴权的版本边界（实测）**：
  - **EDA 4.1.128+（实测）**：客户端把 `readFileFromFileSystem` 白名单化为仅扩展自身目录，
    且扩展安装数据存于内部数据库（磁盘无明文目录），扩展无法获取任何外部文件——
    token 鉴权在此版本段**平台层面不可用**，扩展自动走扫描兜底，
    `eda_status` 显示 `trusted=false`、状态面板显示「端口文件 token 不可读（扫描兜底）」。
    这是预期行为而非故障。Bridge 仍会校验带 token 的连接（常量时间比较）并断开不匹配者。
  - **扫描兜底的固有信任边界**：`trusted=false` 的窗口与 Bridge 之间无共享密钥——
    同机其他进程理论上仍可冒充 Bridge。固定端口方案（2026-12-13）已大幅收窄：
    扩展只连 49620（不再扫描 49621-49629）；Bridge 占用冲突显性失败（冒充会
    降级为可见的拒绝服务，而非静默劫持）；无鉴权连接不得顶替**仍在线**的窗口；
    受信窗口的未决请求不补发给无鉴权重连者；结果回填校验窗口归属。
    残余风险（本机恶意进程在 49620 上抢注离线窗口）属于无共享密钥场景的
    固有边界，如实告知。
  - 端口文件仅写主位置（`%USERPROFILE%`）。同机同用户进程本就可读（同用户同权限），
    跨用户进程不可读——不再提供 Public 共享镜像（见「工作原理」第 2 条）。
- **单实例**：同一机器同一时间只允许一个**活跃** Bridge。第二个 Claude Code 会话
  拉起 Bridge 时，若上一会话仍在活跃使用（`active=true`）则立即退出（stderr 提示
  `another instance is running`）；若上一会话已结束（graceful 期，`active=false`）
  则自动接管，扩展无缝切换。已知的实际限制：第二个会话若在启动时就遇到互斥退出，
  其 MCP 连接不可用，需要重开会话——同一时间只用一个会话做 EDA 操作最稳。
- **多窗口串扰**：多窗口时务必先 `eda_select_window` 或在工具调用里显式传 `windowId`；
  不指定且多于一个窗口时会明确报错（不猜测）。
- 在线/半离线客户端模式下 `getDocumentsPath()`/`getEdaPath()` 返回空字符串、
  `getProjectsPaths()` 不可调用（4.1.128 实测）——扩展的主目录推导链全部失效，
  这正是上述版本边界的成因。
- EDA 扩展菜单在六个场景（开始页/空白页/原理图/符号/PCB/封装）的「EDA MCP Bridge」
  下：Reconnect / Stop Connection / Toggle Auto-Connect / Status Panel / About。
  状态面板显示连接状态、EDA 版本（Beta API 兼容性排查用）与最近 20 条请求。

## 六、卸载

1. EDA：扩展管理器 → EDA MCP Bridge → 卸载，重启 EDA。
2. Claude Code：`claude mcp remove easyeda`，或删除 `.mcp.json` 中对应条目。
3. 删除工程目录 `C:/Users/Administrator/lceda-mcp-bridge/`。
4. 端口文件由 Bridge 退出时自动删除；若曾强杀进程残留，可手动删除
   `%USERPROFILE%\.easyeda-bridge\`（下次启动 Bridge 会自动清理）。

## 七、故障排查

| 现象 | 排查 |
|---|---|
| 扩展提示「仍未找到 Bridge 服务」 | Bridge 未启动（Claude Code 未开会话或 MCP 配置错误）；`node server/index.mjs` 手动跑看 stderr |
| 提示「请开启允许外部交互」 | 扩展管理器 → EDA MCP Bridge → 配置 → 允许外部交互 |
| 面板显示「端口文件 token 不可读」 | 客户端过旧（sys_FileSystem 需 3.2.16x+）或权限未开；功能可用但无鉴权 |
| `eda_run` 频繁超时 | 执行的代码有长阻塞（扩展主线程与执行共用事件循环）；改为分段查询 |
| 端口 49620 被未知进程占用 | Bridge 显性报错退出（exit 3，stderr 说明），**不静默换端口**；排查占用进程（`Get-NetTCPConnection -LocalPort 49620`）或清理残留实例后重试 |
