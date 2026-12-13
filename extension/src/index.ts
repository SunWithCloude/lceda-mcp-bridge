/**
 * EDA MCP Bridge 扩展
 *
 * 面向 Claude Code（MCP）的本机桥接扩展：自动连接本机 Bridge 服务（由 MCP
 * 服务器进程监听），提供类型化查询工具、按 ID 幂等执行与状态面板。
 *
 * 连接层改写自 eext-run-api-gateway v1.0.9（Apache-2.0, © JLCEDA，
 * https://github.com/easyeda/eext-run-api-gateway）。上游用真实故障换来的
 * 连接修复全部保留：WS ID 每次尝试换新、pending 连接集合、心跳迟到豁免、
 * 沉默判定、可见性自愈、看门狗、权限探针、outbox、稳定 windowId
 * （sessionStorage）、记住端口、指数退避。
 *
 * 本作品在上游基础上新增：
 * 1. 端口文件优先发现 + 握手 token 鉴权（Bridge 每次启动生成随机 token
 *    并写入 %USERPROFILE%/.easyeda-bridge/port.json，扩展读文件定向连接，
 *    读不到才回退全范围扫描）。
 * 2. 请求 journal：按请求 ID 幂等——执行完成的结果存入内存 journal，
 *    Bridge 重连后补发同一 ID 直接回放，不再执行代码（防双执行）。
 * 3. 类型化工具处理器：get_status / get_current_document / get_project_info /
 *    list_schematic_components，收敛高危裸 eval 的使用面。
 * 4. 状态面板 iframe：连接状态、EDA 版本、最近 20 条请求可见。
 *
 * 架构：
 *   ┌─────────────┐   MCP(stdio)   ┌────────────────┐  WebSocket   ┌──────────┐
 *   │  Claude Code │ ◄───────────► │  Bridge Server  │ ◄──────────► │ 本扩展    │
 *   │              │   本机拉起     │  (Node.js)      │  固定 49620  │ (EasyEDA)│
 *   └─────────────┘               └────────────────┘              └──────────┘
 */
import * as extensionConfig from '../extension.json';

// ─── 配置 ───────────────────────────────────────────────────────────
// 每次扩展激活都换一个前缀：模块级序号在 reload/热更新后会从 1 重新开始，
// 若旧连接还没被运行时清掉，新实例的 ai-bridge-1 会撞上旧连接，register
// 又会变成空操作（只有重启浏览器才能恢复）。
const WS_ID_PREFIX = `ai-bridge-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
const PERMISSION_PROBE_ID = '__mcp_bridge_permission_probe__';
const PORT_START = 49620;
const PORT_END = 49629;
// 固定端口安全方案（2026-12-13 审查）：Bridge 固定绑定 49620、占用显性失败，
// 扩展不再全范围扫描（扫描会让本机任意进程在协商端口上冒充 Bridge 被连上）。
const FIXED_PORT = PORT_START;
const SERVICE_ID = 'easyeda-bridge';
const PROTOCOL_VERSION = 2;
const RETRY_DELAY_MS = 3000;
const RETRY_DELAY_MAX_MS = 30000;
// 连接尝试卡死自愈阈值：单次 scanAndConnect 的合法耗时上限（端口文件读取已
// 限时 10s×候选 + 每端口握手超时），超过即视为内部 await 挂死，强制作废重扫。
const CONNECTING_STUCK_MS = 45000;
// 端口文件单候选读取限时：BETA 文件 API 在 EDA API 层挂死时会永久 pending
// （4.1.128 实测事故），必须限时兜底。
const PORT_FILE_READ_TIMEOUT_MS = 10000;
// 每轮退避计数首次达到该值时提醒用户去检查桥接服务本身。
const RETRY_HINT_AT = 5;
const HEARTBEAT_INTERVAL_MS = 15000;
// 心跳 tick 迟到超过这个时长，说明定时器被浏览器节流、或者主线程正被一段长任务
// 占着。这两种情况下的「沉默」都不代表连接坏了，本轮不做掉线判定。
// Bridge 端（server/index.mjs）的摘除阈值必须与此对称：HEARTBEAT_INTERVAL_MS
// 与 HEARTBEAT_SILENCE_LIMIT_MS 是跨进程共享契约，改一处要同步改另一处。
const HEARTBEAT_TICK_LATE_MS = 22500;
const HEARTBEAT_SILENCE_LIMIT_MS = 45000;
const CONNECTION_TIMEOUT_MS = 2500; // 每个端口的连接+握手超时
const WATCHDOG_INTERVAL_MS = 30000;
// 断连期间最多暂存多少条待补发消息，以及超过多久就不值得补发了
const OUTBOX_MAX = 16;
const OUTBOX_TTL_MS = 60000;
const STORAGE_KEY_AUTO_CONNECT = 'autoConnectEnabled';
const SESSION_KEY_WINDOW_ID = 'mcpBridge.windowId';
const MBUS_TOPIC_STATUS = 'mcp-bridge-status';
const MBUS_TOPIC_CONTROL = 'mcp-bridge-control';
// 端口文件：Bridge 每次启动覆写，扩展优先从这里读端口与 token
const PORT_FILE_DIR = '.easyeda-bridge';
const PORT_FILE_NAME = 'port.json';
const PORT_FILE_CACHE_TTL_MS = 2000;
// 请求 journal：按 ID 幂等的关键。上限与 TTL 与 Bridge 端结果缓存对齐。
const JOURNAL_MAX = 256;
const JOURNAL_TTL_MS = 10 * 60 * 1000;
// 状态面板展示的最近请求条数
const RECENT_MAX = 20;
// 状态面板 iframe 标识
const STATUS_PANEL_ID = 'mcp-bridge-status-panel';

// ─── 状态 ───────────────────────────────────────────────────────────
let currentPort: number | null = null;
let handshakeVerified = false;
let retryTimer: ReturnType<typeof setTimeout> | null = null;
let heartbeatTimer: ReturnType<typeof setInterval> | null = null;
let watchdogTimer: ReturnType<typeof setInterval> | null = null;
let autoConnectEnabled = true;
let retryCount = 0;
let windowId: string | null = null; // 窗口唯一标识符
let isConnecting = false;
/** 当前连接尝试的开始时间（看门狗卡死自愈用）。 */
let connectingSince = 0;
let connectionSessionId = 0;
let messageBusRegistered = false;
let visibilityBound = false;

// 用户点过「停止连接」之后，看门狗和可见性自愈都不再插手，直到用户手动重连。
let manuallyStopped = false;

// 每次连接尝试都要换一个没用过的 WebSocket ID，原因见 tryConnectToPort。
let wsIdSeq = 0;
let activeWsId: string | null = null;

// 正在扫描、尚未 settle 的 WebSocket ID。取消/停用/重载时要全部关掉，
// 否则它们会在桥接启动后连上但被 attemptFailed 忽略，变成僵尸连接。
const pendingWsIds = new Set<string>();

// 外部交互权限未开启时，重试没有意义；由看门狗/可见性恢复定期复检。
let permissionBlocked = false;
let permissionToastShown = false;

// 上次连上的端口。桥接服务通常固定在同一个端口，记住它能让重连少扫几轮。

// 断连时没能送出去的消息，等重连后补发。
interface OutboxEntry {
	payload: object;
	at: number;
}
let outbox: Array<OutboxEntry> = [];

// 最近一次收到桥接消息的时刻，用来判断连接是否还活着。
let lastInboundAt = 0;
// 上一次心跳 tick 的时刻，用来识别定时器是否被浏览器节流。
let lastHeartbeatTickAt = 0;
// 最近一次「迟到 tick 豁免」的时刻，只用于心跳的沉默判定。
// 与 lastInboundAt 分开，避免豁免抹掉可见性自愈所需的真实沉默时间。
let lastGraceTickAt = 0;

// 本轮连接尝试从端口文件读到的 token。读到端口文件时，握手与注册都携带它；
// 扫描兜底路径下为 null，注册消息不带 token（Bridge 按旧协议接受）。
let portFileToken: string | null = null;
// 端口文件读取失败的结果短缓存，避免重试轮次反复做文件 IO。
let portFileCache: { data: PortFileInfo | null; at: number } = { data: null, at: 0 };

interface PortFileInfo {
	port: number;
	pid: number;
	token: string;
	at: number;
}

// ─── 请求 journal（按 ID 幂等）───────────────────────────────────────
//
// Bridge 重连后会对未决请求补发同一 UUID。没有 journal 时补发就是二次执行：
// EDA 里的写改动会真实发生两次。journal 命中且未过期 → 直接回放已存结果。
//
// 幂等边界（须如实转达用户，不得夸大）：journal 只保护「Bridge 重连后补发
// 同一 UUID」的场景。MCP 层超时后 Claude Code 重试会产生新 UUID，journal
// 无法匹配，仍会再次执行——这一点在 eda_run 的返回文案与文档中写明。

interface JournalEntry {
	type: 'result' | 'error';
	id: string;
	result?: unknown;
	error?: string;
	at: number;
}

const journal = new Map<string, JournalEntry>();
// 正在执行中的请求 ID。同名请求在执行期间到达直接拒绝，防止并发双执行。
const inFlightRequests = new Set<string>();

function journalPruneExpired(now: number): void {
	for (const [id, entry] of journal) {
		if (now - entry.at > JOURNAL_TTL_MS) {
			journal.delete(id);
		}
	}
}

function journalPut(entry: JournalEntry): void {
	const now = Date.now();
	journalPruneExpired(now);
	journal.delete(entry.id); // 同 id 重放写入时移到末尾，保持 FIFO 淘汰语义正确
	journal.set(entry.id, entry);
	if (journal.size > JOURNAL_MAX) {
		const overflow = journal.size - JOURNAL_MAX;
		const oldest = Array.from(journal.keys()).slice(0, overflow);
		for (const id of oldest) {
			journal.delete(id);
		}
	}
}

function journalGet(id: string): JournalEntry | null {
	const entry = journal.get(id);
	if (!entry) {
		return null;
	}
	if (Date.now() - entry.at > JOURNAL_TTL_MS) {
		journal.delete(id);
		return null;
	}
	return entry;
}

/** 状态面板用的最近请求列表（journal 尾部，FIFO）。 */
function recentRequests(): Array<{ id: string; type: string; summary: string; at: number }> {
	const entries = Array.from(journal.values()).slice(-RECENT_MAX).reverse();
	return entries.map((entry) => {
		let summary: string;
		if (entry.type === 'error') {
			summary = entry.error ?? '';
		}
		else {
			try {
				summary = JSON.stringify(entry.result) ?? 'null';
			}
			catch {
				summary = '(unserializable)';
			}
		}
		if (summary.length > 120) {
			summary = `${summary.slice(0, 117)}...`;
		}
		return { id: entry.id, type: entry.type, summary, at: entry.at };
	});
}

function getConnectionStatus(): {
	connected: boolean;
	connecting: boolean;
	port: number | null;
	windowId: string | null;
	retryCount: number;
	stopped: boolean;
	permissionBlocked: boolean;
	edaVersion: string;
	protocolVersion: number;
	journalSize: number;
	hasToken: boolean;
} {
	return {
		connected: handshakeVerified,
		connecting: isConnecting,
		port: currentPort,
		windowId,
		retryCount,
		stopped: manuallyStopped,
		permissionBlocked,
		edaVersion: getEdaVersion(),
		protocolVersion: PROTOCOL_VERSION,
		journalSize: journal.size,
		hasToken: portFileToken !== null,
	};
}

function getEdaVersion(): string {
	try {
		return eda.sys_Environment.getEditorCurrentVersion(true);
	}
	catch {
		return 'unknown';
	}
}

type SendOutcome = 'sent' | 'queued' | 'failed';

interface GatewayControlRequest {
	command: 'reconnect' | 'stop';
}

interface GatewayControlResponse {
	handled: boolean;
	connected: boolean;
	windowId: string | null;
}

function ensureMessageBusServices(): void {
	if (messageBusRegistered)
		return;

	eda.sys_MessageBus.rpcService(MBUS_TOPIC_STATUS, () => ({
		...getConnectionStatus(),
		recent: recentRequests(),
	}));
	eda.sys_MessageBus.rpcService(MBUS_TOPIC_CONTROL, (request?: GatewayControlRequest): GatewayControlResponse => {
		if (request?.command === 'reconnect') {
			performReconnect();
		}
		else if (request?.command === 'stop') {
			performStopConnection(false);
		}

		return {
			handled: true,
			connected: handshakeVerified,
			windowId,
		};
	});

	messageBusRegistered = true;
}

function nextConnectionSessionId(): number {
	connectionSessionId += 1;
	return connectionSessionId;
}

function isConnectionSessionActive(sessionId: number): boolean {
	return sessionId === connectionSessionId;
}

// ─── WebSocket 句柄 ─────────────────────────────────────────────────

/**
 * 生成一个全新的 WebSocket ID。
 *
 * 官方 sys_WebSocket.register 有一条硬约束：对同一个 ID、如果已存在处于活跃
 * 状态的连接，新传入的地址和回调都不会生效。扫描端口时若复用一个固定 ID，
 * 上一个端口的连接只要还没关干净，后面所有 register 就都成了空操作——扩展
 * 会一直报「未找到 Bridge 服务」，连手动重连也救不回来。所以每次尝试换一个
 * 新 ID，从根上绕开这个状态。（改写自上游 nextWsId）
 */
function nextWsId(): string {
	wsIdSeq += 1;
	return `${WS_ID_PREFIX}-${wsIdSeq}`;
}

function closeWebSocketById(id: string | null): void {
	if (!id)
		return;
	try {
		eda.sys_WebSocket.close(id);
	}
	catch { /* 连接可能早就不在了，关闭失败无需处理 */ }
}

function closeActiveWebSocket(): void {
	closeWebSocketById(activeWsId);
	activeWsId = null;
}

function isExternalPermissionError(err: unknown): boolean {
	const message = err instanceof Error ? err.message : String(err);
	return /外部交互|external interaction|permission|权限/i.test(message);
}

function showExternalPermissionToast(): void {
	if (permissionToastShown) {
		return;
	}
	permissionToastShown = true;
	eda.sys_Message.showToastMessage(
		eda.sys_I18n.text('External interaction required'),
		ESYS_ToastMessageType.ERROR,
	);
}

/**
 * 探测扩展的外部交互权限是否已开启。
 *
 * `close` 会先做权限检查，再做「ID 是否注册」检查：权限未开启时抛权限错误，
 * 已开启时抛「不存在已注册的连接」。因此这里不会创建任何连接。
 * （改写自上游 checkExternalInteractionPermission）
 */
function checkExternalInteractionPermission(): boolean {
	try {
		eda.sys_WebSocket.close(PERMISSION_PROBE_ID);
		return true;
	}
	catch (err: unknown) {
		const message = err instanceof Error ? err.message : String(err);
		// 权限已开启时，close 只会因为「ID 未注册」而抛错
		if (/不存在已注册|not registered/i.test(message)) {
			return true;
		}
		if (!permissionBlocked) {
			console.error('[MCP-Bridge] External interaction probe failed:', message);
		}
		permissionBlocked = true;
		showExternalPermissionToast();
		return false;
	}
}

function closePendingWebSockets(): void {
	for (const id of pendingWsIds) {
		closeWebSocketById(id);
	}
	pendingWsIds.clear();
}

/**
 * 向桥接服务发送一条消息。
 *
 * @param payload - 消息内容
 * @param queueOnFailure - 连接不可用时是否留到重连后补发
 * @returns `sent` 已送出；`queued` 已进补发队列；`failed` 内容无法序列化，重试也没用
 * （改写自上游 sendToBridge）
 */
function sendToBridge(payload: object, queueOnFailure = false): SendOutcome {
	let text: string;
	try {
		text = JSON.stringify(payload);
	}
	catch (err: unknown) {
		// 内容本身序列化不了，补发多少次都一样，不进队列
		console.warn('[MCP-Bridge] Failed to serialize message:', err instanceof Error ? err.message : String(err));
		return 'failed';
	}

	if (activeWsId) {
		try {
			eda.sys_WebSocket.send(activeWsId, text);
			return 'sent';
		}
		catch (err: unknown) {
			if (isExternalPermissionError(err)) {
				permissionBlocked = true;
				showExternalPermissionToast();
			}
			console.warn('[MCP-Bridge] Failed to send:', err instanceof Error ? err.message : String(err));
		}
	}

	if (queueOnFailure) {
		enqueueOutbox(payload);
		return 'queued';
	}
	return 'failed';
}

/**
 * 暂存一条发不出去的消息，等重连后补发。
 *
 * 执行结果只有一次发送机会：连接在执行期间断掉，这条结果就永久丢了，可 EDA
 * 里的改动是真实发生过的。请求方只看到「窗口已断开」，重试一遍就做了第二次。
 * 留着重连后补发，配合 journal 与稳定 windowId，请求方至少还有机会认领结果。
 * （改写自上游 enqueueOutbox）
 */
function enqueueOutbox(payload: object): void {
	outbox.push({ payload, at: Date.now() });
	if (outbox.length > OUTBOX_MAX) {
		outbox.splice(0, outbox.length - OUTBOX_MAX);
	}
}

function flushOutbox(): void {
	if (outbox.length === 0)
		return;

	const now = Date.now();
	// 太旧的结果请求方早已按超时处理，补发只会造成困惑
	const queued = outbox.filter(entry => now - entry.at <= OUTBOX_TTL_MS);
	outbox = [];

	for (let i = 0; i < queued.length; i++) {
		if (sendToBridge(queued[i].payload) !== 'sent') {
			outbox = queued.slice(i);
			return;
		}
	}
}

// ─── 端口文件 ────────────────────────────────────────────────────────

/**
 * 收集用户主目录（%USERPROFILE%）候选。
 *
 * 真机实测（EDA 4.1.93）：getDocumentsPath() 可能返回空字符串（BETA API 实现
 * 缺陷），所以不依赖单一来源：
 * 1. getDocumentsPath() 非空 → 取其父目录；
 * 2. getProjectsPaths() / getEdaPath() 返回的路径里用 `\Users\<name>` 段反推
 *    （工程与 EDA 目录默认都在用户主目录之下）。
 * 所有来源失败不致命——连接流程会回退扫描兜底。
 */
async function collectHomeCandidates(): Promise<Array<string>> {
	const candidates: Array<string> = [];
	const push = (value: string | null | undefined): void => {
		if (typeof value === 'string' && value.length > 0 && !candidates.includes(value)) {
			candidates.push(value);
		}
	};

	try {
		const documentsPath = await eda.sys_FileSystem.getDocumentsPath();
		if (typeof documentsPath === 'string' && documentsPath.length > 0) {
			const sep = documentsPath.includes('\\') ? '\\' : '/';
			const idx = documentsPath.lastIndexOf(sep);
			if (idx > 0) {
				push(documentsPath.slice(0, idx));
			}
		}
	}
	catch { /* 客户端不支持或权限未开，忽略 */ }

	// 从任意含 `\Users\<name>` 的路径反推主目录
	const extractHome = (value: string): string | null => {
		const match = /^(.+[\\/])Users[\\/]([^\\/]+)/.exec(value);
		return match ? `${match[1]}Users${match[1].includes('\\') ? '\\' : '/'}${match[2]}` : null;
	};

	try {
		const projectPaths = await eda.sys_FileSystem.getProjectsPaths();
		for (const projectPath of Array.isArray(projectPaths) ? projectPaths : []) {
			push(extractHome(projectPath));
		}
	}
	catch { /* 在线客户端可能不支持，忽略 */ }

	try {
		const edaPath = await eda.sys_FileSystem.getEdaPath();
		if (typeof edaPath === 'string' && edaPath.length > 0) {
			push(extractHome(edaPath));
		}
	}
	catch { /* 忽略 */ }

	return candidates;
}

/**
 * 校验端口文件内容并规整为 PortFileInfo；字段不合法一律视为无效。
 */
function parsePortFileInfo(parsed: Partial<PortFileInfo> | null): PortFileInfo | null {
	if (!parsed || typeof parsed !== 'object') {
		return null;
	}
	const { port, pid, token } = parsed;
	if (!Number.isInteger(port) || Number(port) < PORT_START || Number(port) > PORT_END) {
		return null;
	}
	if (!Number.isInteger(pid) || Number(pid) <= 0) {
		return null;
	}
	if (typeof token !== 'string' || !/^[0-9a-f]{32}$/.test(token)) {
		return null;
	}
	return { port: Number(port), pid: Number(pid), token, at: Number(parsed.at) || 0 };
}

/**
 * 读取 Bridge 写下的端口文件 `%USERPROFILE%/.easyeda-bridge/port.json`。
 *
 * 扩展主进程没有 Node API，文件访问走 sys_FileSystem（BETA，仅客户端有效，
 * 需要外部交互权限）。主目录候选见 collectHomeCandidates；对每个候选直接
 * readFileFromFileSystem 试读（不依赖 existsPathInFileSystem——真机实测该
 * API 对存在的路径可能返回 false）。全部候选失败则返回 null，连接流程回退
 * 全范围扫描，行为与上游一致。
 *
 * 读取失败结果短缓存 PORT_FILE_CACHE_TTL_MS，避免重试轮次反复做文件 IO。
 */
async function readPortFile(): Promise<PortFileInfo | null> {
	const now = Date.now();
	if (now - portFileCache.at < PORT_FILE_CACHE_TTL_MS) {
		return portFileCache.data;
	}

	const result = await readPortFileUncached();
	portFileCache = { data: result, at: now };
	return result;
}

async function readPortFileUncached(): Promise<PortFileInfo | null> {
	// 候选顺序：
	// 1. C:\Users\Public\.easyeda-bridge\port.json —— Bridge 的共享镜像（首选）。
	//    真机实测在线客户端拿不到任何含用户名的路径（getDocumentsPath/getEdaPath
	//    返回空、getProjectsPaths 仅限离线客户端），Public 路径恒定、无需推导。
	//    系统盘非 C: 的罕见配置会落到后续候选或扫描兜底。
	// 2. home 候选推导（离线/半离线客户端可用，见 collectHomeCandidates）。
	const uris: Array<string> = [
		`C:\\Users\\Public\\${PORT_FILE_DIR}\\${PORT_FILE_NAME}`,
		`C:/Users/Public/${PORT_FILE_DIR}/${PORT_FILE_NAME}`,
	];
	for (const home of await collectHomeCandidates()) {
		const sep = home.includes('\\') ? '\\' : '/';
		uris.push(`${home}${sep}${PORT_FILE_DIR}${sep}${PORT_FILE_NAME}`);
	}

	for (const uri of uris) {
		try {
			// 单候选限时：BETA 文件 API 挂死时永久 pending，会把整个连接循环
			// 卡在 await 上（isConnecting 永久 true，看门狗致盲）。超时视为候选不存在。
			const attempt = (async () => {
				const file = await eda.sys_FileSystem.readFileFromFileSystem(uri);
				if (!file) {
					return null;
				}
				const text = await file.text();
				return parsePortFileInfo(JSON.parse(text) as Partial<PortFileInfo>);
			})().catch(() => null);
			const parsed = await Promise.race([
				attempt,
				new Promise<null>(resolve => setTimeout(() => resolve(null), PORT_FILE_READ_TIMEOUT_MS)),
			]);
			if (parsed) {
				return parsed;
			}
			// 候选不存在 / 读取失败 / 超时，试下一个
		}
		catch {
			// 候选不存在或读取失败，试下一个
		}
	}
	return null;
}

// ─── 连接流程控制 ────────────────────────────────────────────────────

function cancelConnectionFlow(resetRetryCount = true): void {
	nextConnectionSessionId();
	isConnecting = false;
	clearRetryTimer();
	stopHeartbeat();
	handshakeVerified = false;
	currentPort = null;
	windowId = null;
	if (resetRetryCount) {
		retryCount = 0;
	}
	closePendingWebSockets();
	closeActiveWebSocket();
}

function performReconnect(): void {
	eda.sys_Message.showToastMessage(eda.sys_I18n.text('Reconnecting...'));
	manuallyStopped = false;
	// 手动重连时重新检查权限，未开启则再次提示
	permissionToastShown = false;
	cancelConnectionFlow();
	if (!checkExternalInteractionPermission()) {
		return;
	}
	permissionBlocked = false;
	void scanAndConnect();
}

function performStopConnection(showToast = true): void {
	manuallyStopped = true;
	cancelConnectionFlow();
	if (showToast) {
		eda.sys_Message.showToastMessage(eda.sys_I18n.text('Connection stopped'));
	}
}

/**
 * 掉线后立即重连。
 */
function reconnectAfterDrop(): void {
	cancelConnectionFlow();
	if (!autoConnectEnabled || manuallyStopped || permissionBlocked)
		return;
	void scanAndConnect();
}

async function dispatchControlCommand(command: GatewayControlRequest['command']): Promise<void> {
	try {
		const response = await eda.sys_MessageBus.rpcCall(MBUS_TOPIC_CONTROL, { command }, 500) as GatewayControlResponse;
		if (response?.handled) {
			if (command === 'stop') {
				eda.sys_Message.showToastMessage(eda.sys_I18n.text('Connection stopped'));
			}
			return;
		}
	}
	catch { /* messageBus 不可用时退回本窗口直接执行 */ }

	ensureMessageBusServices();
	if (command === 'reconnect') {
		performReconnect();
	}
	else {
		performStopConnection();
	}
}

// ─── 生命周期 ────────────────────────────────────────────────────────

/**
 * 扩展激活入口（onStartupFinished 自动启动）
 */
// eslint-disable-next-line unused-imports/no-unused-vars
export function activate(status?: 'onStartupFinished', arg?: string): void {
	ensureMessageBusServices();
	bindVisibilityRecovery();

	const storedValue = eda.sys_Storage.getExtensionUserConfig(STORAGE_KEY_AUTO_CONNECT);
	autoConnectEnabled = storedValue !== false;

	startWatchdog();

	if (autoConnectEnabled) {
		if (checkExternalInteractionPermission()) {
			permissionBlocked = false;
			void scanAndConnect();
		}
	}
}

/**
 * 扩展停用时清理资源
 */
export function deactivate(): void {
	stopWatchdog();
	cancelConnectionFlow(false);
}

// ─── 菜单操作 ────────────────────────────────────────────────────────

/**
 * 手动重新连接（菜单项）
 */
export function reconnect(): void {
	void dispatchControlCommand('reconnect');
}

/**
 * 打开状态面板（菜单项）
 */
export function openStatusPanel(): void {
	void (async () => {
		try {
			await eda.sys_IFrame.openIFrame('/iframe/status.html', 420, 560, STATUS_PANEL_ID, {
				title: 'EDA MCP Bridge',
				minimizeButton: true,
			});
			eda.sys_Message.showToastMessage(eda.sys_I18n.text('Status panel opened'));
		}
		catch (err: unknown) {
			console.error('[MCP-Bridge] Failed to open status panel:', err);
			eda.sys_Message.showToastMessage(
				err instanceof Error ? err.message : String(err),
				ESYS_ToastMessageType.ERROR,
			);
		}
	})();
}

/**
 * 关于对话框（菜单项）
 */
export async function about(): Promise<void> {
	let status: string;

	// 通过 messageBus 获取 WebSocket 连接状态
	let statusInfo = { connected: false, connecting: false, port: 0, windowId: null, retryCount: 0, stopped: false, permissionBlocked: false };
	try {
		statusInfo = await eda.sys_MessageBus.rpcCall(MBUS_TOPIC_STATUS, undefined, 300) as typeof statusInfo;
	}
	// eslint-disable-next-line unused-imports/no-unused-vars
	catch (e) {}

	if (statusInfo?.connected) {
		const portInfo = `Connected (port ${statusInfo.port})`;
		const windowInfo = statusInfo.windowId ? `\nWindow ID: ${statusInfo.windowId}` : '\nWindow ID: (not registered)';
		status = `${portInfo}${windowInfo}`;
	}
	else if (statusInfo?.connecting) {
		status = 'Connecting...';
	}
	else if (statusInfo?.stopped) {
		status = 'Disconnected (stopped manually)';
	}
	else if (statusInfo?.permissionBlocked) {
		status = 'Disconnected (external interaction disabled)';
	}
	else if (statusInfo?.retryCount) {
		status = `Disconnected (retry #${statusInfo.retryCount})`;
	}
	else {
		status = 'Disconnected';
	}

	eda.sys_Dialog.showInformationMessage(
		`EDA MCP Bridge v${extensionConfig.version} (protocol v${PROTOCOL_VERSION})\nEDA v${getEdaVersion()}\n${status}`,
		'About',
	);
}

/**
 * 切换自动连接开关（菜单项）
 */
export async function toggleAutoConnect(): Promise<void> {
	const enabled = eda.sys_Storage.getExtensionUserConfig(STORAGE_KEY_AUTO_CONNECT) !== false;
	const nextEnabled = !enabled;
	await eda.sys_Storage.setExtensionUserConfig(STORAGE_KEY_AUTO_CONNECT, nextEnabled);

	// 只改存储不改内存的话，开关要等下次启动 EDA 才生效。
	autoConnectEnabled = nextEnabled;

	eda.sys_Message.showToastMessage(
		eda.sys_I18n.text(nextEnabled ? 'Auto-Connect enabled' : 'Auto-Connect disabled'),
	);

	if (nextEnabled) {
		manuallyStopped = false;
		permissionToastShown = false;
		if (!handshakeVerified && !isConnecting) {
			if (!checkExternalInteractionPermission()) {
				return;
			}
			permissionBlocked = false;
			retryCount = 0;
			void scanAndConnect();
		}
	}
	else {
		performStopConnection(false);
	}
}

/**
 * 停止连接并取消重试（菜单项）
 */
export function stopConnection(): void {
	void dispatchControlCommand('stop');
}

// ─── 端口扫描与连接 ──────────────────────────────────────────────────

// rememberedPort / readRememberedPort / rememberPort 已随固定端口方案移除
// （2026-12-13 审查）：端口候选不再依赖记忆端口，sys_Storage 里的历史值
// 自然废弃。

/**
 * 取本窗口的标识，同一个标签页内保持不变。
 *
 * sessionStorage 的生命周期正好对应「一个标签页」：刷新后保留、关闭即失效，
 * 而且不同标签页之间天然隔离，不会撞 ID。（改写自上游 resolveWindowId）
 */
function resolveWindowId(): string {
	try {
		const cached = sessionStorage.getItem(SESSION_KEY_WINDOW_ID);
		if (cached) {
			return cached;
		}

		const created = crypto.randomUUID();
		sessionStorage.setItem(SESSION_KEY_WINDOW_ID, created);
		return created;
	}
	catch { /* sessionStorage 不可用时退回一次性 ID，行为与旧版一致 */ }

	return crypto.randomUUID();
}

/**
 * 端口尝试顺序（固定端口安全方案，与 server 端同步）：
 * 1. 端口文件读到 → 只试该端口（失败后由重试轮次重读文件，Bridge 重启也跟得上）
 * 2. 读不到 → 只试固定端口 49620
 *
 * 不再做全范围扫描：扫描会让本机任意进程在协商端口上冒充 Bridge、被扩展
 * 连上并执行其下发的代码（安全审查 H-1 扩展侧残余风险）。Bridge 端固定
 * 绑定 49620、占用时显性失败报错，静默换端口能力已废除。
 */
function portCandidates(portFileInfo: PortFileInfo | null): Array<number> {
	if (portFileInfo) {
		return [portFileInfo.port];
	}
	return [FIXED_PORT];
}

/**
 * 计算下一次重试的等待时间。（改写自上游 nextRetryDelayMs）
 *
 * 不设重试上限：Bridge 完全可能比 EDA 晚启动（由 Claude Code 会话拉起），
 * 一旦扩展彻底放弃，用户就只剩手动点菜单一条路。
 */
function nextRetryDelayMs(): number {
	const exponent = Math.min(Math.max(retryCount - 1, 0), 10);
	return Math.min(RETRY_DELAY_MS * 2 ** exponent, RETRY_DELAY_MAX_MS);
}

/**
 * 扫描端口并通过 WebSocket + 握手验证连接 Bridge Server。
 *
 * 每轮先读端口文件：读到则定向连接（token 一并取出用于握手鉴权）；读不到
 * 则退回上游的全范围扫描。不使用 HTTP fetch（EasyEDA 网页端为 HTTPS，
 * fetch http://127.0.0.1 会被 Mixed Content 拦截），只走 eda.sys_WebSocket。
 */
async function scanAndConnect(): Promise<void> {
	if (isConnecting) {
		return;
	}

	const sessionId = nextConnectionSessionId();
	isConnecting = true;
	connectingSince = Date.now();
	clearRetryTimer();

	try {
		const portFileInfo = await readPortFile();
		if (!isConnectionSessionActive(sessionId) || permissionBlocked) {
			return;
		}
		portFileToken = portFileInfo?.token ?? null;

		for (const port of portCandidates(portFileInfo)) {
			if (!isConnectionSessionActive(sessionId) || permissionBlocked) {
				return;
			}

			const found = await tryConnectToPort(port, sessionId);
			if (!isConnectionSessionActive(sessionId) || permissionBlocked) {
				return;
			}

			if (found) {
				currentPort = port;
				retryCount = 0;
				startHeartbeat(sessionId);
				return;
			}
		}

		if (permissionBlocked) {
			return;
		}

		retryCount++;
		const delayMs = nextRetryDelayMs();
		const hint = portFileInfo
			? 'Port file pointed bridge unreachable, re-reading'
			: 'No bridge server found on fixed port';
		console.warn(`[MCP-Bridge] ${hint} ${FIXED_PORT}, retrying in ${delayMs}ms...`);

		if (retryCount === RETRY_HINT_AT) {
			eda.sys_Message.showToastMessage(
				eda.sys_I18n.text('Bridge still not found'),
				ESYS_ToastMessageType.WARNING,
			);
		}
		else {
			eda.sys_Message.showToastMessage(
				`${eda.sys_I18n.text('Bridge not found, retrying in ', undefined, undefined, String(Math.round(delayMs / 1000)))} (${retryCount})`,
			);
		}

		scheduleRetry(sessionId, delayMs);
	}
	finally {
		if (isConnectionSessionActive(sessionId)) {
			isConnecting = false;
		}
	}
}

/**
 * 尝试通过 WebSocket 连接到指定端口，等待握手验证。
 *
 * 流程：
 * 1. 用一个全新的 WS ID register 连接（不复用，见 nextWsId 的说明）
 * 2. 等待服务端主动发送 handshake 消息
 * 3. 校验 handshake.service === SERVICE_ID；若本地持有端口文件 token 且
 *    handshake 携带 token，则二者必须一致——防止连到占用端口的无关进程
 * 4. 回发 register（携带端口文件 token，若有），发送成功才算连接成功
 * 5. 超时 CONNECTION_TIMEOUT_MS 仍未成功 → 关闭并返回 false
 *
 * @returns true = 握手成功且连接保持；false = 超时或验证失败
 * （改写自上游 tryConnectToPort）
 */
function tryConnectToPort(port: number, sessionId: number): Promise<boolean> {
	return new Promise((resolve) => {
		let settled = false;
		// 超时/失败后底层连接仍可能把已排队的消息送进来，用这个标记全部忽略，
		// 否则一次迟到的 handshake 会把全局状态改成「已连接」。
		let attemptFailed = false;
		let timer: ReturnType<typeof setTimeout>;

		const wsId = nextWsId();

		const settle = (success: boolean) => {
			if (settled)
				return;
			settled = true;
			pendingWsIds.delete(wsId);
			clearTimeout(timer);

			if (success) {
				activeWsId = wsId;
			}
			else {
				attemptFailed = true;
				if (activeWsId === wsId) {
					activeWsId = null;
				}
				closeWebSocketById(wsId);
			}

			resolve(success);
		};

		if (!isConnectionSessionActive(sessionId)) {
			resolve(false);
			return;
		}

		pendingWsIds.add(wsId);
		timer = setTimeout(() => settle(false), CONNECTION_TIMEOUT_MS);

		handshakeVerified = false;

		try {
			eda.sys_WebSocket.register(
				wsId,
				`ws://127.0.0.1:${port}/eda`,
				// 收到消息的回调（在扫描阶段处理握手，后续处理业务消息）
				async (event: MessageEvent) => {
					// 本端口已判定失败（超时/服务不符），迟到消息不再影响全局状态；
					// 兜底再关一次，避免 dispatch 已开始执行时留下未关闭的句柄。
					if (attemptFailed) {
						closeWebSocketById(wsId);
						return;
					}

					// 会话已被取代（用户手动重连或停止），这条连接不再属于当前流程
					if (!isConnectionSessionActive(sessionId)) {
						closeWebSocketById(wsId);
						return;
					}

					lastInboundAt = Date.now();

					try {
						const msg = JSON.parse(event.data) as BridgeMessage;

						// 握手验证
						if (msg.type === 'handshake') {
							if (msg.service !== SERVICE_ID) {
								console.warn(`[MCP-Bridge] Handshake failed: unexpected service "${msg.service}"`);
								settle(false);
								return;
							}

							// 本地持有端口文件 token 时交叉校验 Bridge 身份
							if (portFileToken && typeof msg.token === 'string' && msg.token !== portFileToken) {
								console.warn('[MCP-Bridge] Handshake failed: token mismatch with port file');
								settle(false);
								return;
							}

							// 先认领这条连接，sendToBridge 需要知道用哪个句柄
							activeWsId = wsId;

							const id = resolveWindowId();
							// 注册消息发不出去，说明连接没真正可用，别把它当成功
							if (sendToBridge({
								type: 'register',
								windowId: id,
								token: portFileToken ?? undefined,
								timestamp: Date.now(),
							}) !== 'sent') {
								settle(false);
								return;
							}

							windowId = id;
							handshakeVerified = true;
							// 连接成功说明权限可用，允许下次权限丢失时再次提示
							permissionBlocked = false;
							permissionToastShown = false;
							eda.sys_Message.showToastMessage(
								`${eda.sys_I18n.text('Bridge connected (port ', undefined, undefined, String(port))})`,
							);
							settle(true);
							// 断连期间攒下的执行结果，现在有机会送出去了
							flushOutbox();
							return;
						}

						// 非握手消息：扫描阶段忽略，已连接后正常处理
						if (!handshakeVerified)
							return;

						// 非阻塞派发：单个挂起调用（BETA API 偶发 hang，实测 4.1.128 的 delete）
						// 不得堵死整个消息泵。结果按 id 回送，乱序无影响。
						void handleMessage(msg).catch((err: unknown) => {
							console.error('[MCP-Bridge] async handleMessage error:', err);
						});
					}
					catch (err: unknown) {
						console.error('[MCP-Bridge] Failed to handle message:', err);
					}
				},
				// 连接建立回调（此时等待服务端主动发送 handshake）
				() => {},
			);
		}
		catch (e: unknown) {
			// register 本身抛异常（如权限未开启）
			console.error('[MCP-Bridge] Failed to register WebSocket:', e);
			if (isExternalPermissionError(e)) {
				permissionBlocked = true;
				showExternalPermissionToast();
			}
			settle(false);
		}
	});
}

// ─── 心跳检测 ────────────────────────────────────────────────────────
// （改写自上游 startHeartbeat / sendHeartbeat / stopHeartbeat，逻辑不变）

function startHeartbeat(sessionId: number): void {
	stopHeartbeat();

	const now = Date.now();
	lastInboundAt = now;
	lastHeartbeatTickAt = now;
	lastGraceTickAt = now;

	heartbeatTimer = setInterval(() => {
		if (!isConnectionSessionActive(sessionId)) {
			stopHeartbeat();
			return;
		}

		if (!handshakeVerified)
			return;

		const tickAt = Date.now();
		const sinceLastTick = tickAt - lastHeartbeatTickAt;
		lastHeartbeatTickAt = tickAt;

		// tick 明显迟到有两种成因：后台标签页的定时器被浏览器节流甚至冻结，或者
		// 执行中的代码长时间占着主线程（执行的代码与心跳共用同一个事件循环）。
		// 两种情况下心跳都没能按时发出，对端的沉默不代表连接坏了。放过这一轮，
		// 先补一次心跳，下一轮再按正常标准判断。
		if (sinceLastTick > HEARTBEAT_TICK_LATE_MS) {
			// 只重置沉默判定的锚点，不改写 lastInboundAt：后者要如实反映
			// 「最后一次真正收到消息」的时刻，供可见性自愈判断。
			lastGraceTickAt = tickAt;
			sendHeartbeat();
			return;
		}

		if (tickAt - Math.max(lastInboundAt, lastGraceTickAt) > HEARTBEAT_SILENCE_LIMIT_MS) {
			console.warn('[MCP-Bridge] Heartbeat timeout, reconnecting...');
			reconnectAfterDrop();
			return;
		}

		sendHeartbeat();
	}, HEARTBEAT_INTERVAL_MS);
}

function sendHeartbeat(): void {
	// 心跳过期就没有意义了，不进补发队列
	if (sendToBridge({
		type: 'ping',
		id: `hb-${Date.now()}`,
		timestamp: Date.now(),
	}) !== 'sent') {
		// send 失败说明已断开
		reconnectAfterDrop();
		return;
	}

	// 连接仍可用：把之前 send 失败暂存的结果补发出去。否则队列只会在下一次
	// 握手时被处理，一次短暂的发送失败会让结果一直留到 TTL 过期。
	flushOutbox();
}

function stopHeartbeat(): void {
	if (heartbeatTimer) {
		clearInterval(heartbeatTimer);
		heartbeatTimer = null;
	}
}

// ─── 重试 ────────────────────────────────────────────────────────────

function scheduleRetry(sessionId: number, delayMs: number): void {
	clearRetryTimer();
	retryTimer = setTimeout(() => {
		retryTimer = null;
		if (!isConnectionSessionActive(sessionId)) {
			return;
		}
		void scanAndConnect();
	}, delayMs);
}

function clearRetryTimer(): void {
	if (retryTimer) {
		clearTimeout(retryTimer);
		retryTimer = null;
	}
}

// ─── 掉线自愈 ────────────────────────────────────────────────────────
// （改写自上游 bindVisibilityRecovery / startWatchdog，逻辑不变）

/**
 * 标签页回到前台时恢复连接。
 */
function bindVisibilityRecovery(): void {
	if (visibilityBound)
		return;
	if (typeof document === 'undefined' || typeof document.addEventListener !== 'function')
		return;

	document.addEventListener('visibilitychange', () => {
		if (document.visibilityState !== 'visible')
			return;
		if (!autoConnectEnabled || manuallyStopped || isConnecting)
			return;

		if (permissionBlocked) {
			// 用户可能刚在扩展管理器里开启权限，切回前台时立即复检
			if (checkExternalInteractionPermission()) {
				permissionBlocked = false;
				retryCount = 0;
				clearRetryTimer();
				void scanAndConnect();
			}
			return;
		}

		if (handshakeVerified) {
			// 本地仍标记为已连接，但后台冻结期间心跳可能早已停摆、对端也已经
			// 摘掉窗口。真实收信沉默超过掉线判定上限就重连，否则补一次心跳探测。
			if (Date.now() - lastInboundAt > HEARTBEAT_SILENCE_LIMIT_MS) {
				console.warn('[MCP-Bridge] Connection stale after tab became visible, reconnecting...');
				reconnectAfterDrop();
			}
			else {
				sendHeartbeat();
			}
			return;
		}

		retryCount = 0;
		clearRetryTimer();
		void scanAndConnect();
	});

	visibilityBound = true;
}

/**
 * 兜底看门狗：连接既没建立、也没有在连、也没排重试，就把流程重新拉起来。
 */
function startWatchdog(): void {
	if (watchdogTimer)
		return;

	watchdogTimer = setInterval(() => {
		if (!autoConnectEnabled || manuallyStopped)
			return;
		if (permissionBlocked) {
			// 权限被拒绝时不做无意义的重试，定期复检；用户开启后自动恢复
			if (checkExternalInteractionPermission()) {
				permissionBlocked = false;
				retryCount = 0;
				void scanAndConnect();
			}
			return;
		}
		if (handshakeVerified)
			return;
		if (isConnecting) {
			// 卡死自愈：内部 await（如端口文件 BETA 读取）挂死时 finally 不执行，
			// isConnecting 永久 true 会把看门狗永久致盲（4.1.128 实测事故）。
			// 超过合法耗时上限的尝试强制作废，走下方重扫。
			if (Date.now() - connectingSince < CONNECTING_STUCK_MS)
				return;
			isConnecting = false;
		}
		void scanAndConnect();
	}, WATCHDOG_INTERVAL_MS);
}

function stopWatchdog(): void {
	if (watchdogTimer) {
		clearInterval(watchdogTimer);
		watchdogTimer = null;
	}
}

// ─── 消息处理 ────────────────────────────────────────────────────────

interface BridgeMessage {
	type: 'execute' | 'tool' | 'ping' | 'pong' | 'handshake' | 'result' | 'error';
	id?: string;
	code?: string;
	tool?: string;
	args?: unknown;
	service?: string;
	token?: string;
	result?: unknown;
	error?: string;
	timestamp?: number;
}

// ─── 类型化工具处理器 ────────────────────────────────────────────────
//
// 只调用本机 API 文档（easyeda-api skill references）核实过的签名，不猜方法名。
// 涉及 BETA 接口：dmt_SelectControl.getCurrentDocumentInfo（EDA v3.2+）。
// 状态面板与 about() 会显示当前 EDA 版本号，便于兼容性排查。

type ToolHandler = (args: unknown) => Promise<unknown>;

// EDMT_EditorDocumentType.SCHEMATIC_PAGE 的运行时值。
// @jlceda/pro-api-types 是纯类型包，枚举无运行时对象，值取自官方文档。
const DOCUMENT_TYPE_SCHEMATIC_PAGE = 1;

/** 安全取值：单个 getter 失败不影响整个投影。 */
function getState<T>(get: () => T): T | undefined {
	try {
		return get();
	}
	catch {
		return undefined;
	}
}

// 器件搜索结果缓存：search_devices 时按 uuid 存完整搜索项对象，
// place_device 传 uuid 从这里取回调 create（搜索项对象不可跨 eda_run 请求存续，
// 且 create 的 DeviceRef 需要 libraryUuid 等完整字段——直传缓存对象最稳）。
// 类型包 0.4.19 无 batchSearchDevices（Beta 未收录），用 search(key,...)。
const DEVICE_CACHE_MAX = 64;
const deviceSearchCache = new Map<string, ILIB_DeviceSearchItem>();

const toolHandlers: Record<string, ToolHandler> = {
	get_status: async () => {
		return getConnectionStatus();
	},

	get_current_document: async () => {
		const doc = await eda.dmt_SelectControl.getCurrentDocumentInfo();
		if (!doc) {
			throw new Error('no active document');
		}
		return {
			documentType: doc.documentType,
			uuid: doc.uuid,
			tabId: doc.tabId,
			parentProjectUuid: doc.parentProjectUuid,
		};
	},

	get_project_info: async () => {
		const info = await eda.dmt_Project.getCurrentProjectInfo();
		if (!info) {
			throw new Error('no active project');
		}
		// IDMT_ProjectItem 为纯数据接口，整体透传（不猜字段）
		return info;
	},

	list_schematic_components: async () => {
		const doc = await eda.dmt_SelectControl.getCurrentDocumentInfo();
		if (!doc || doc.documentType !== DOCUMENT_TYPE_SCHEMATIC_PAGE) {
			throw new Error('current document is not a schematic page (documentType !== 1)');
		}
		const components = await eda.sch_PrimitiveComponent.getAll(undefined, false);
		// 投影白名单仅取 ISCH_PrimitiveComponent 实际存在的 getter（已核对类型包）；
		// 器件「值」不在图元状态里，需要时用 eda_run 查 OtherProperty 或库信息。
		return components.map(component => ({
			primitiveId: getState(() => component.getState_PrimitiveId()),
			designator: getState(() => component.getState_Designator()),
			componentType: getState(() => component.getState_ComponentType()),
			subPartName: getState(() => component.getState_SubPartName()),
			footprint: getState(() => component.getState_Footprint()),
			x: getState(() => component.getState_X()),
			y: getState(() => component.getState_Y()),
			rotation: getState(() => component.getState_Rotation()),
			mirror: getState(() => component.getState_Mirror()),
		}));
	},

	// ─── 写路径类型化工具（v1.1.0）─────────────────────────────────────
	// 目标：把高频画图操作从裸 eval 收敛为结构化调用。
	// 全部作用于「当前焦点文档」，创建类操作需先切换到目标工程/图页。
	// API 签名均已对照本机 references 核实（含 BETA 标注）。

	search_devices: async (args) => {
		const wd = String((args as { wd?: unknown }).wd ?? '').trim();
		if (!wd) {
			throw new Error('wd is required');
		}
		const limitRaw = Number((args as { limit?: unknown }).limit ?? 5);
		const limit = Math.min(Math.max(Number.isInteger(limitRaw) ? limitRaw : 5, 1), 10);
		const devices = await eda.lib_Device.search(wd, undefined, undefined, undefined, limit, 1);
		return (devices ?? []).map((device) => {
			// 缓存完整搜索项：place_device 传 uuid 时从这里取回完整对象调 create
			if (device.uuid) {
				deviceSearchCache.set(device.uuid, device);
				while (deviceSearchCache.size > DEVICE_CACHE_MAX) {
					const oldest = deviceSearchCache.keys().next().value;
					if (oldest === undefined) {
						break;
					}
					deviceSearchCache.delete(oldest);
				}
			}
			return {
				uuid: device.uuid,
				name: device.name,
				libraryUuid: device.libraryUuid,
				symbol: device.symbolName ?? null,
				footprint: device.footprintName ?? null,
			};
		});
	},

	place_device: async (args) => {
		const { uuid, x, y } = args as { uuid?: unknown; x?: unknown; y?: unknown; rotation?: unknown; mirror?: unknown };
		if (typeof uuid !== 'string' || !uuid) {
			throw new Error('uuid is required（先调 search_devices）');
		}
		const device = deviceSearchCache.get(uuid);
		if (!device) {
			throw new Error(`device uuid not in search cache（先调 search_devices 刷新缓存）: ${uuid}`);
		}
		const doc = await eda.dmt_SelectControl.getCurrentDocumentInfo();
		if (!doc || doc.documentType !== DOCUMENT_TYPE_SCHEMATIC_PAGE) {
			throw new Error('current document is not a schematic page — 先打开目标图页');
		}
		const rest = args as { rotation?: unknown; mirror?: unknown };
		const rotation = Number.isFinite(Number(rest.rotation)) ? Number(rest.rotation) : undefined;
		const mirror = typeof rest.mirror === 'boolean' ? rest.mirror : undefined;
		const comp = await eda.sch_PrimitiveComponent.create(device, Number(x), Number(y), undefined, rotation, mirror);
		const primitiveId = getState(() => comp?.getState_PrimitiveId()) ?? null;
		if (!primitiveId) {
			throw new Error('create returned no primitiveId');
		}
		return {
			primitiveId,
			designator: getState(() => comp?.getState_Designator()) ?? null,
			x: getState(() => comp?.getState_X()) ?? null,
			y: getState(() => comp?.getState_Y()) ?? null,
		};
	},

	get_device_pins: async (args) => {
		const primitiveId = String((args as { primitiveId?: unknown }).primitiveId ?? '');
		if (!primitiveId) {
			throw new Error('primitiveId is required');
		}
		const pins = await eda.sch_PrimitiveComponent.getAllPinsByPrimitiveId(primitiveId);
		return (pins ?? []).map(pin => ({
			pinPrimitiveId: getState(() => pin.getState_PrimitiveId()) ?? null,
			number: getState(() => pin.getState_PinNumber()) ?? null,
			name: getState(() => pin.getState_PinName()) ?? null,
			x: getState(() => pin.getState_X()) ?? null,
			y: getState(() => pin.getState_Y()) ?? null,
		}));
	},

	draw_wire: async (args) => {
		const { points, net } = args as { points?: unknown; net?: unknown };
		if (!Array.isArray(points) || points.length < 2) {
			throw new Error('points 需为 [[x1,y1],[x2,y2],...] 至少 2 个点');
		}
		// sch_PrimitiveWire.create 的 line 参数是扁平数组 [x1,y1,x2,y2,...]（官方 T 型示例），
		// 不是嵌套点对——嵌套会直接 'create failed!'。
		const line = points.flatMap((p) => {
			if (!Array.isArray(p) || p.length < 2 || !Number.isFinite(Number(p[0])) || !Number.isFinite(Number(p[1]))) {
				throw new Error(`invalid point: ${JSON.stringify(p)}`);
			}
			return [Number(p[0]), Number(p[1])];
		});
		const doc = await eda.dmt_SelectControl.getCurrentDocumentInfo();
		if (!doc || doc.documentType !== DOCUMENT_TYPE_SCHEMATIC_PAGE) {
			throw new Error('current document is not a schematic page — 先打开目标图页');
		}
		const wire = await eda.sch_PrimitiveWire.create(line, typeof net === 'string' && net ? net : undefined);
		const primitiveId = getState(() => wire?.getState_PrimitiveId()) ?? null;
		if (!primitiveId) {
			throw new Error('create returned no primitiveId');
		}
		return { primitiveId, net: getState(() => wire?.getState_Net()) ?? null };
	},

	place_netflag: async (args) => {
		const { kind, net, x, y } = args as { kind?: unknown; net?: unknown; x?: unknown; y?: unknown; rotation?: unknown };
		const kinds = ['Power', 'Ground', 'AnalogGround', 'ProtectGround'];
		if (typeof kind !== 'string' || !kinds.includes(kind)) {
			throw new Error(`kind must be one of ${kinds.join('|')}`);
		}
		if (typeof net !== 'string' || !net) {
			throw new Error('net is required（如 VCC / GND）');
		}
		const doc = await eda.dmt_SelectControl.getCurrentDocumentInfo();
		if (!doc || doc.documentType !== DOCUMENT_TYPE_SCHEMATIC_PAGE) {
			throw new Error('current document is not a schematic page — 先打开目标图页');
		}
		const rotation = Number.isFinite(Number((args as { rotation?: unknown }).rotation)) ? Number((args as { rotation?: unknown }).rotation) : undefined;
		const flag = await eda.sch_PrimitiveComponent.createNetFlag(kind as 'Power' | 'Ground' | 'AnalogGround' | 'ProtectGround', net, Number(x), Number(y), rotation);
		const primitiveId = getState(() => flag?.getState_PrimitiveId()) ?? null;
		if (!primitiveId) {
			throw new Error('createNetFlag returned no primitiveId');
		}
		return { primitiveId };
	},

	create_project: async (args) => {
		const name = String((args as { name?: unknown }).name ?? '').trim();
		if (!name) {
			throw new Error('name is required');
		}
		const uuid = await eda.dmt_Project.createProject(name);
		if (!uuid) {
			throw new Error('createProject returned undefined');
		}
		return { uuid };
	},

	open_project: async (args) => {
		const uuid = String((args as { uuid?: unknown }).uuid ?? '');
		if (!uuid) {
			throw new Error('uuid is required');
		}
		const opened = await eda.dmt_Project.openProject(uuid);
		// 0.4.19 类型包无 waitForReady/getReadyState（Beta 未收录），轮询当前工程确认切换
		let currentProject: string | null = null;
		for (let i = 0; i < 20; i++) {
			await new Promise(resolve => setTimeout(resolve, 500));
			const info = await eda.dmt_Project.getCurrentProjectInfo();
			if (info?.name) {
				currentProject = info.name;
				if (info.data?.length) {
					break;
				}
			}
		}
		return { uuid, opened, currentProject };
	},

	list_schematic_pages: async () => {
		const schematics = await eda.dmt_Schematic.getAllSchematicsInfo();
		const current = await eda.dmt_Project.getCurrentProjectInfo();
		return {
			currentProject: current?.name ?? null,
			schematics: (schematics ?? []).map(s => ({
				uuid: s.uuid,
				name: s.name,
				pages: (s.page ?? []).map(p => ({ uuid: p.uuid, name: p.name })),
			})),
		};
	},

	open_schematic_page: async (args) => {
		const pageUuid = String((args as { pageUuid?: unknown }).pageUuid ?? '');
		if (!pageUuid) {
			throw new Error('pageUuid is required（list_schematic_pages 查询）');
		}
		const tabId = await eda.dmt_EditorControl.openDocument(pageUuid);
		if (!tabId) {
			throw new Error('openDocument returned undefined');
		}
		await eda.dmt_EditorControl.activateDocument(tabId);
		// 等图页渲染稳定再返回，避免紧随其后的放置/连线命中未就绪画布
		await new Promise(resolve => setTimeout(resolve, 1200));
		const doc = await eda.dmt_SelectControl.getCurrentDocumentInfo();
		return { tabId, documentType: doc?.documentType ?? null, uuid: doc?.uuid ?? null };
	},
};

async function handleMessage(msg: BridgeMessage): Promise<void> {
	if (msg.type === 'ping') {
		sendToBridge({
			type: 'pong',
			id: msg.id,
			timestamp: Date.now(),
		});
		return;
	}

	// pong 无需额外处理：收到消息时已经刷新过活跃时间
	if (msg.type === 'pong') {
		return;
	}

	if (msg.type === 'execute') {
		await handleExecute(msg);
		return;
	}

	if (msg.type === 'tool') {
		await handleTool(msg);
	}
}

/**
 * 执行看门狗：EDA BETA API 偶发挂起（实测 4.1.128 的 sch_PrimitiveComponent.delete），
 * 超时后向调用方返回错误并释放队列；底层调用继续在后台运行（副作用可能迟到，
 * 结果以实际图面状态为准，不做盲目重试）。
 */
const EXECUTE_WATCHDOG_MS = 120000;
function withWatchdog<T>(promise: Promise<T>): Promise<T | { __watchdogTimeout: true }> {
	// 底层 promise 晚期失败必须持有 handler：扩展宿主 JS 引擎行为不一，
	// 防 unhandled rejection 把扩展静默打死（race 本身会挂 handler，这里双保险）。
	promise.catch(() => { /* 超时已应答，晚期失败无需处理 */ });
	return Promise.race([
		promise,
		new Promise<{ __watchdogTimeout: true }>((resolve) => {
			setTimeout(() => resolve({ __watchdogTimeout: true }), EXECUTE_WATCHDOG_MS);
		}),
	]);
}

/**
 * 共享的幂等执行框架：execute 与 tool 都走这里。
 *
 * - 无 id 直接拒绝（journal 与补发都以 id 为锚点，无 id 无法参与幂等协议）
 * - id 在执行中 → 拒绝（防并发双执行）
 * - id 在 journal 且未过期 → 回放已存结果，不执行
 * - 否则执行，结果（或错误）写入 journal 后推送 Bridge
 */
async function runWithJournal(msg: BridgeMessage, run: () => Promise<JournalEntry>): Promise<void> {
	if (!msg.id) {
		sendToBridge({
			type: 'error',
			error: 'missing request id',
			timestamp: Date.now(),
		});
		return;
	}

	const id = msg.id;

	if (inFlightRequests.has(id)) {
		sendToBridge({
			type: 'error',
			id,
			error: 'request already running',
			timestamp: Date.now(),
		});
		return;
	}

	const cached = journalGet(id);
	if (cached) {
		// Bridge 重连补发同一 UUID：直接回放，不执行代码
		sendToBridge(cached, true);
		return;
	}

	inFlightRequests.add(id);
	try {
		let entry = await run();
		// 结果含循环引用之类序列化不了的内容时降级为错误项，journal 与推送保持一致
		try {
			JSON.stringify(entry);
		}
		catch {
			entry = { type: 'error', id, error: 'Failed to serialize result', at: Date.now() };
		}
		journalPut(entry);
		sendToBridge(entry, true);
	}
	finally {
		inFlightRequests.delete(id);
	}
}

async function handleExecute(msg: BridgeMessage): Promise<void> {
	await runWithJournal(msg, async () => {
		try {
			// 使用 AsyncFunction 执行代码，允许 await；看门狗防 BETA API 挂起堵队列
			const AsyncFunction = Object.getPrototypeOf(async () => {}).constructor;
			const fn = new AsyncFunction('eda', msg.code ?? '');
			const raced = await withWatchdog(fn(eda));
			if (raced && typeof raced === 'object' && (raced as { __watchdogTimeout?: boolean }).__watchdogTimeout === true) {
				return {
					type: 'error' as const,
					id: msg.id!,
					error: `execute watchdog: ${EXECUTE_WATCHDOG_MS / 1000}s 超时（EDA API 挂起已释放队列；调用可能仍在后台完成，结果以实际图面状态为准）`,
					at: Date.now(),
				};
			}
			const result = raced;
			return {
				type: 'result' as const,
				id: msg.id!,
				result: result !== undefined ? result : null,
				at: Date.now(),
			};
		}
		catch (err: unknown) {
			return {
				type: 'error' as const,
				id: msg.id!,
				error: err instanceof Error ? err.message : String(err),
				at: Date.now(),
			};
		}
	});
}

async function handleTool(msg: BridgeMessage): Promise<void> {
	await runWithJournal(msg, async () => {
		try {
			const handler = toolHandlers[msg.tool ?? ''];
			if (!handler) {
				return {
					type: 'error' as const,
					id: msg.id!,
					error: `unknown tool: ${msg.tool ?? ''}`,
					at: Date.now(),
				};
			}
			const raced = await withWatchdog(handler(msg.args));
			if (raced && typeof raced === 'object' && (raced as { __watchdogTimeout?: boolean }).__watchdogTimeout === true) {
				return {
					type: 'error' as const,
					id: msg.id!,
					error: `tool watchdog: ${EXECUTE_WATCHDOG_MS / 1000}s 超时（EDA API 挂起已释放队列；调用可能仍在后台完成，结果以实际图面状态为准）`,
					at: Date.now(),
				};
			}
			const result = raced;
			return {
				type: 'result' as const,
				id: msg.id!,
				result: result !== undefined ? result : null,
				at: Date.now(),
			};
		}
		catch (err: unknown) {
			return {
				type: 'error' as const,
				id: msg.id!,
				error: err instanceof Error ? err.message : String(err),
				at: Date.now(),
			};
		}
	});
}

// ─── 心跳共享常量核对注释 ─────────────────────────────────────────────
// Bridge 端（server/index.mjs）：
//   PING_INTERVAL_MS = 15000（与 HEARTBEAT_INTERVAL_MS 对称）
//   WINDOW_SILENCE_LIMIT_MS = 45000（与 HEARTBEAT_SILENCE_LIMIT_MS 对称）
// 双端阈值写为共享常量，修改时必须两处同步。
