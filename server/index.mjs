#!/usr/bin/env node
import { Buffer } from 'node:buffer';
import crypto from 'node:crypto';
import fs from 'node:fs';
/**
 * EDA MCP Bridge — 本机 Bridge / MCP 服务器（单文件，无构建步骤）
 *
 * 双职责：
 * 1. stdio MCP 服务器：由 Claude Code 按会话自动拉起，暴露 eda_status /
 *    eda_select_window / eda_tool / eda_run / eda_read_result 五个工具。
 * 2. WebSocket 服务端：固定绑定 49620（安全审查决议，见 listenFixed），等待 EDA 扩展（EDA MCP
 *    Bridge）连入，转发 MCP 请求。
 *
 * 协议契约（与 extension/src/index.ts 双端共享，修改必须同步）：
 * - Bridge 连接建立后立即发 {type:'handshake', service, token, version}；
 *   扩展校验 service，并（若持有端口文件 token）交叉校验 token。
 * - 扩展回 {type:'register', windowId, token?}；token 存在且与本进程 token
 *   不一致 → 立即断连；缺失（扫描兜底路径）→ 接受但标记 trusted=false。
 * - 心跳：本进程每 PING_INTERVAL_MS 发 ping；扩展回复 pong。窗口超过
 *   WINDOW_SILENCE_LIMIT_MS 无任何入站消息 → 摘除。两值与扩展端
 *   HEARTBEAT_INTERVAL_MS / HEARTBEAT_SILENCE_LIMIT_MS 对称。
 * - 请求：{type:'execute'|'tool', id, code|tool, args}；扩展回
 *   {type:'result'|'error', id, ...}。所有 id 由本进程生成 UUID。
 * - 幂等边界：扩展端 journal 只防「WS 重连后补发同一 UUID」的双执行；
 *   MCP 超时后重试会产生新 UUID，不受 journal 保护——eda_run 超时文案
 *   与文档必须如实说明，不得承诺「消灭全部双执行」。
 *
 * 日志纪律：stdout 专用于 MCP JSON-RPC，一切日志走 stderr。
 *
 * 连接层设计参考 eext-run-api-gateway v1.0.9（Apache-2.0, © JLCEDA）。
 */
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import process from 'node:process';

import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { WebSocketServer } from 'ws';
import { z } from 'zod';

// ─── 常量（与扩展端共享契约）─────────────────────────────────────────
const FIXED_PORT = 49620;
const SERVICE_ID = 'easyeda-bridge';
const PROTOCOL_VERSION = 2;
const PING_INTERVAL_MS = 15000; // 与扩展端 HEARTBEAT_INTERVAL_MS 对称
const WINDOW_SILENCE_LIMIT_MS = 45000; // 与扩展端 HEARTBEAT_SILENCE_LIMIT_MS 对称
const HANDSHAKE_TIMEOUT_MS = 2500; // 与扩展端 CONNECTION_TIMEOUT_MS 对称
const RESULT_CACHE_MAX = 256; // 与扩展端 JOURNAL_MAX 对齐
const REQUEST_TIMEOUT_MS_DEFAULT = 30000;
const REQUEST_TIMEOUT_MS_MAX = 120000;
// WS 重连后对未决请求的补发次数上限（复用原 UUID；扩展端 journal 保证不双执行）
const RESEND_LIMIT = 1;
const PORT_DIR = '.easyeda-bridge';
const PORT_FILE_NAME = 'port.json';
// 会话结束（stdin 关闭/SIGTERM）后 Bridge 不立即退出，保持扩展连接这么久；
// 期间新会话的 Bridge 可接管（协商下一端口），本进程检测到被接管立即让位。
const GRACEFUL_EXIT_MS = 5 * 60 * 1000;
const TAKEOVER_CHECK_MS = 5000;

// ─── 状态 ───────────────────────────────────────────────────────────
const bridgeToken = crypto.randomBytes(16).toString('hex'); // 每次启动新生成的 32 位随机 hex
let listenPort = null;

/** windowId → { ws, lastSeen, trusted } */
const windows = new Map();
/** requestId → { windowId, kind, payload, resolve, reject, timer, resends } */
const pending = new Map();
/** requestId → { type:'result'|'error', result?, error?, at, windowId } */
const resultCache = new Map();
/** 会话内当前选中窗口；单窗口时自动生效 */
let activeWindowId = null;

const log = (...args) => console.error('[eda-mcp-bridge]', ...args);

// ─── 单实例互斥 ─────────────────────────────────────────────────────
//
// 第二个 Claude Code 会话拉起本进程时，若上一个 Bridge 还活着（端口文件里
// pid 可探测），立即退出——否则端口文件会被覆写、先起的 Bridge 被静默孤立。

function isPidAlive(pid) {
	try {
		process.kill(pid, 0);
		return true;
	}
	catch (err) {
		if (err.code === 'ESRCH') {
			return false; // 进程已死
		}
		// EPERM 等：进程存在但无权探活，保守视为活着
		return true;
	}
}

/**
 * 单实例互斥 + 优雅接管（固定端口版）。
 * - pid 活且 active=true：真活跃（另一会话在用），本实例退出。
 * - pid 活且 active=false：上一会话已结束、正在 5 分钟延迟退出——接管。
 *   固定端口下接管信号 = 先覆写端口文件（pid=本进程），旧实例的 takeover
 *   检测器（5s 周期）看到 pid 变更会立即让位释放 49620，本进程随后绑定。
 * - pid 死：正常启动。
 * 返回 'takeover' | 'clean'。
 */
function checkSingleInstance() {
	try {
		const file = path.join(os.homedir(), PORT_DIR, PORT_FILE_NAME);
		const raw = fs.readFileSync(file, 'utf-8');
		const info = JSON.parse(raw);
		if (Number.isInteger(info.pid) && info.pid > 0 && info.pid !== process.pid && isPidAlive(info.pid)) {
			if (info.active === false) {
				log(`previous instance is gracefully exiting (pid=${info.pid}), taking over.`);
				writePortFile(FIXED_PORT, true);
				return 'takeover';
			}
			log(`another instance is running (pid=${info.pid}), exiting.`);
			process.exit(2);
		}
		log(`stale port file found (pid=${info.pid} dead), continuing.`);
	}
	catch {
		// 无端口文件或内容不可读：正常启动
	}
	return 'clean';
}

// ─── 端口文件 ───────────────────────────────────────────────────────
// 格式：{"port":49620,"pid":12345,"token":"<32位随机hex>","at":<unix-ms>,"active":bool}

/** 常量时间比较，防时序侧信道；长度不等直接 false（timingSafeEqual 遇不等长会抛异常）。 */
function tokenMatches(presented) {
	if (typeof presented !== 'string' || presented.length !== bridgeToken.length) {
		return false;
	}
	return crypto.timingSafeEqual(Buffer.from(presented, 'utf-8'), Buffer.from(bridgeToken, 'utf-8'));
}

function portFilePaths() {
	// 仅主位置 %USERPROFILE%\.easyeda-bridge\port.json。
	// 历史版本曾双写 %SystemDrive%\Users\Public\... 共享镜像（为旧版客户端扩展
	// 兜底读取）。安全审查（2026-12-13）认定：Public 固定路径使 token 对所有
	// 本机用户可读，等于把 HTTP API（/api/tool → eda_run = EDA 内任意代码）的
	// 钥匙交给任意低权限进程；且 4.1.128 扩展本就读不到任何路径（文件读取
	// 白名单化），镜像已无收益——移除。LEGACY_PORT_FILE_PATHS 仅用于清理残留。
	return [path.join(os.homedir(), PORT_DIR, PORT_FILE_NAME)];
}

const LEGACY_PORT_FILE_PATHS = [
	path.join((process.env.SystemDrive ?? 'C:') + path.sep, 'Users', 'Public', PORT_DIR, PORT_FILE_NAME),
];

function writePortFile(port, active = true) {
	const payload = {
		port,
		pid: process.pid,
		token: bridgeToken,
		at: Date.now(),
		active,
	};
	const text = JSON.stringify(payload, null, 2);
	const file = portFilePaths()[0];
	try {
		fs.mkdirSync(path.dirname(file), { recursive: true });
		// 原子写（temp + rename）：扩展侧不会读到半截 JSON
		const tmp = `${file}.${process.pid}.tmp`;
		fs.writeFileSync(tmp, text, 'utf-8');
		fs.renameSync(tmp, file);
	}
	catch (err) {
		log(`failed to write ${file}: ${err.message}`);
	}
	log(`port file written: ${file} (port=${port}, pid=${process.pid}, active=${active})`);
	// 主位置必须成功，否则单实例探测与人工诊断都失去依据
	if (!fs.existsSync(file)) {
		throw new Error('failed to write primary port file');
	}
	// 本进程已持有单实例锁，清理历史 Public 镜像残留是安全的
	for (const legacy of LEGACY_PORT_FILE_PATHS) {
		try {
			fs.rmSync(legacy, { force: true });
		}
		catch { /* 忽略 */ }
	}
}

function removePortFile() {
	for (const file of [...portFilePaths(), ...LEGACY_PORT_FILE_PATHS]) {
		try {
			fs.rmSync(file, { force: true });
		}
		catch (err) {
			log(`failed to remove ${file}: ${err.message}`);
		}
	}
	log('port files removed.');
}

// ─── WebSocket 服务端 ───────────────────────────────────────────────

const httpServer = http.createServer((req, res) => {
	// 本机自动化直连通道：回环 + token 双重校验。
	// 目的：脚本/自动化客户端直接调用常驻 Bridge，不再各自拉起 MCP 进程
	// （避免互斥误伤、扩展反复重连、EDA 焦点状态反复重建）。
	res.setHeader('Content-Type', 'application/json; charset=utf-8');
	const sendJson = (code, obj) => {
		res.statusCode = code;
		res.end(JSON.stringify(obj));
	};
	const remote = req.socket.remoteAddress ?? '';
	const isLoopback = remote === '127.0.0.1' || remote === '::1' || remote === '::ffff:127.0.0.1';
	if (!isLoopback) {
		sendJson(403, { ok: false, error: 'loopback only' });
		return;
	}
	const url = new URL(req.url ?? '/', 'http://127.0.0.1');
	// token 只认 x-bridge-token header，不接受 query 参数——URL 里的 token 会进
	// 各类日志/历史，且 query 形式更易被构造为无预检跨站请求
	if (!tokenMatches(req.headers['x-bridge-token'])) {
		sendJson(401, { ok: false, error: 'bad or missing token' });
		return;
	}

	if (req.method === 'GET' && url.pathname === '/api/status') {
		const windowList = [...windows.entries()].map(([windowId, w]) => ({
			windowId,
			connected: Boolean(w.ws),
			trusted: w.trusted,
		}));
		sendJson(200, { ok: true, port: listenPort, pid: process.pid, windows: windowList });
		return;
	}

	if (req.method === 'POST' && url.pathname === '/api/tool') {
		const chunks = [];
		let size = 0;
		let tooBig = false;
		req.on('data', (chunk) => {
			size += chunk.length;
			if (size > 2 * 1024 * 1024) {
				tooBig = true;
				return;
			}
			chunks.push(chunk);
		});
		req.on('end', () => {
			if (tooBig) {
				sendJson(413, { ok: false, error: 'body too large' });
				return;
			}
			let body;
			try {
				body = JSON.parse(Buffer.concat(chunks).toString('utf-8'));
			}
			catch {
				sendJson(400, { ok: false, error: 'invalid JSON body' });
				return;
			}
			const timeoutMs = Math.min(
				Math.max(Number.isFinite(Number(body.timeoutMs)) ? Number(body.timeoutMs) : REQUEST_TIMEOUT_MS_DEFAULT, 1000),
				REQUEST_TIMEOUT_MS_MAX,
			);
			const windowId = typeof body.windowId === 'string' && body.windowId ? body.windowId : undefined;
			Promise.resolve().then(async () => {
				if (body.kind === 'run') {
					const code = typeof body.code === 'string' ? body.code : '';
					if (!code.trim()) {
						return { status: 400, body: { ok: false, error: 'code is required' } };
					}
					return { status: 200, body: await requestWindow('execute', { code, timeoutMs }, windowId, timeoutMs) };
				}
				if (body.kind === 'tool') {
					const tool = typeof body.tool === 'string' ? body.tool : '';
					if (!tool) {
						return { status: 400, body: { ok: false, error: 'tool is required' } };
					}
					const args = body.args && typeof body.args === 'object' && !Array.isArray(body.args) ? body.args : {};
					return { status: 200, body: await requestWindow('tool', { tool, args }, windowId, timeoutMs) };
				}
				return { status: 400, body: { ok: false, error: 'kind must be \'run\' | \'tool\'' } };
			}).then(out => sendJson(out.status, out.body)).catch(err => sendJson(500, { ok: false, error: String(err?.message ?? err) }));
		});
		return;
	}

	sendJson(404, { ok: false, error: 'not found' });
});

// maxPayload 4MiB：合法消息上限是渲染结果回传（base64 大图），默认 100MiB 过宽，
// 收紧以防本机进程用超大帧做内存 DoS
let shuttingDown = false;

// ─── 固定端口绑定 ───────────────────────────────────────────────────
// 安全审查（2026-12-13）决议：废除 49620-49629 协商扫描，固定绑定 49620。
// 端口扫描能力 = 本机任意进程可在协商端口上冒充 Bridge 被扩展连上（静默
// 劫持：结果投毒/代码注入）。固定端口 + 抢占 + 显性失败把该风险降级为
// 拒绝服务——占用即报错退出，用户可见。扩展端同步收紧为只连 49620（v1.1.4）。

const PORT_BIND_RETRY_MS = 500;
const PORT_BIND_MAX_WAIT_MS = 15000;

/** 直接对 httpServer 做固定绑定；占用时轮询等待（接管场景旧实例 ~5s 内让位）。 */
async function listenFixed() {
	const deadline = Date.now() + PORT_BIND_MAX_WAIT_MS;
	let lastErr = null;
	while (Date.now() < deadline) {
		// graceful 期间不得继续绑定——否则会出现「已进入 5 分钟退出流程却
		// 占着端口」的僵尸实例（测试实测复现过）
		if (shuttingDown) {
			log('shut down during port acquisition; aborting bind.');
			process.exit(0);
		}
		try {
			await new Promise((resolve, reject) => {
				// 配对监听器：失败轮次 'listening' 永不触发，必须显式移除，
				// 否则逐轮累积触发 MaxListenersExceededWarning
				function onError(err) {
					httpServer.off('listening', onListen);
					reject(err);
				}
				function onListen() {
					httpServer.off('error', onError);
					resolve();
				}
				httpServer.once('error', onError);
				httpServer.once('listening', onListen);
				httpServer.listen(FIXED_PORT, '127.0.0.1');
			});
			if (shuttingDown) {
				try {
					httpServer.close();
				}
				catch { /* not listening */ }
				log('bound after shutdown started; releasing immediately.');
				process.exit(0);
			}
			return;
		}
		catch (err) {
			lastErr = err;
			try {
				// 传 callback：close 未在监听时把 ERR_SERVER_NOT_RUNNING 交给
				// callback 而不是 emit——不传会因无监听器直接崩进程
				httpServer.close(() => {});
			}
			catch { /* not listening */ }
			await new Promise(resolve => setTimeout(resolve, PORT_BIND_RETRY_MS));
		}
	}
	// 显性失败：绝不静默换端口。能走到这里说明 49620 被一个既不是活跃
	// Bridge（互斥已挡）、也不是让位中实例（15s 足够让位）的进程占着——
	// 极可能为冒充进程或异常残留。
	log(`fatal: port ${FIXED_PORT} occupied by unknown process (${lastErr?.code ?? lastErr?.message ?? 'unknown'}); refusing to fall back to scanning.`);
	log('If this is NOT a leftover bridge instance, another local process may be impersonating the bridge. Investigate before retrying.');
	process.exit(3);
}

const wss = new WebSocketServer({ server: httpServer, path: '/eda', maxPayload: 4 * 1024 * 1024 });

// ws 库会把 httpServer 的 'error' 事件转发到 wss 实例上再 emit 一次——绑定
// 重试期间的 EADDRINUSE 会因此变成 uncaught 'error' 直接崩进程（真机复现）。
// 两侧挂常驻兜底 handler；真实绑定错误由 listenFixed 的 reject 路径处理。
httpServer.on('error', () => {});
wss.on('error', () => {});

function sendToClient(ws, payload) {
	if (ws.readyState === ws.OPEN) {
		ws.send(JSON.stringify(payload));
	}
}

function findWindowByWs(ws) {
	for (const [windowId, entry] of windows) {
		if (entry.ws === ws) {
			return windowId;
		}
	}
	return null;
}

function dropWindow(windowId, reason) {
	const entry = windows.get(windowId);
	if (!entry) {
		return;
	}
	windows.delete(windowId);
	try {
		entry.ws.close();
	}
	catch { /* already gone */ }
	log(`window dropped: ${windowId} (${reason})`);
	if (activeWindowId === windowId) {
		activeWindowId = null;
	}
}

/** 登记窗口；重复 windowId 视为重连，返回旧 entry 供补发逻辑使用。 */
function registerWindow(windowId, ws, tokenOk) {
	const previous = windows.get(windowId) ?? null;
	windows.set(windowId, { ws, lastSeen: Date.now(), trusted: tokenOk });
	if (activeWindowId === null && windows.size === 1) {
		activeWindowId = windowId;
	}
	return previous;
}

/** WS 重连后对未决请求的一次补发（复用原 UUID；扩展端 journal 防双执行）。 */
function resendPendingFor(windowId) {
	let resent = 0;
	// 必须用重连后的新连接发送：req.ws 是下发时捕获的旧连接，此刻已关闭
	const currentEntry = windows.get(windowId);
	if (!currentEntry || !currentEntry.ws) {
		return;
	}
	for (const [requestId, req] of pending) {
		if (req.windowId !== windowId || req.resends >= RESEND_LIMIT) {
			continue;
		}
		// 原请求发往受信窗口时，补发对象也必须受信——防无鉴权重连者截获
		// 请求载荷（含 eda_run 代码原文）
		if (req.trusted && !currentEntry.trusted) {
			continue;
		}
		req.resends += 1;
		req.ws = currentEntry.ws;
		sendToClient(currentEntry.ws, req.payload);
		clearTimeout(req.timer);
		req.timer = setTimeout(() => settleTimeout(requestId), REQUEST_TIMEOUT_MS_DEFAULT);
		resent++;
	}
	if (resent > 0) {
		log(`resent ${resent} pending request(s) to reconnected window ${windowId}`);
	}
}

wss.on('connection', (ws, req) => {
	const remote = req.socket.remoteAddress;
	// 纵深防御：listen 已绑 127.0.0.1，upgrade 路径再校验一次
	// （HTTP request handler 的回环校验不覆盖 WS upgrade）
	if (remote !== '127.0.0.1' && remote !== '::1' && remote !== '::ffff:127.0.0.1') {
		log(`ws connection rejected (non-loopback): ${remote}`);
		ws.close();
		return;
	}
	log(`ws connection from ${remote}`);

	// 握手超时：连接建立后 HANDSHAKE_TIMEOUT_MS 内未 register → 断开
	const handshakeTimer = setTimeout(() => {
		if (!findWindowByWs(ws)) {
			log('handshake timeout, closing.');
			ws.close();
		}
	}, HANDSHAKE_TIMEOUT_MS);
	ws.on('close', () => clearTimeout(handshakeTimer));

	// handshake 不下发 token：任何匿名连接在 register 之前都能收到 handshake，
	// 带 token 等于把 HTTP API 钥匙（/api/tool → eda_run）发给本机任意进程。
	// 扩展端校验是条件式的（仅当本地持有 token 且 handshake 带 token 才比对），
	// 缺省安全（extension/src/index.ts 握手分支已核对）。
	sendToClient(ws, {
		type: 'handshake',
		service: SERVICE_ID,
		version: PROTOCOL_VERSION,
		timestamp: Date.now(),
	});

	ws.on('message', (data) => {
		let msg;
		try {
			msg = JSON.parse(data.toString());
		}
		catch {
			return;
		}

		switch (msg.type) {
			case 'register': {
				clearTimeout(handshakeTimer);
				const windowId = typeof msg.windowId === 'string' && msg.windowId ? msg.windowId : null;
				if (!windowId) {
					log('register without windowId, closing.');
					ws.close();
					return;
				}
				// token 校验：扩展带了 token 就必须与本进程一致（常量时间比较）；
				// 缺失视为扫描兜底（trusted=false）
				if (typeof msg.token === 'string' && !tokenMatches(msg.token)) {
					log(`register token mismatch for window ${windowId}, closing.`);
					ws.close();
					return;
				}
				const tokenOk = tokenMatches(msg.token);
				// 无鉴权连接不得顶替仍在线的窗口——防冒充者抢注 windowId 截获
				// 后续请求。正常重连时旧连接已关闭（readyState 非 OPEN）不受影响；
				// 偶发竞态由扩展端重试循环自愈。
				const existing = windows.get(windowId);
				const existingLive = existing?.ws
					&& existing.ws.readyState === existing.ws.OPEN
					&& existing.ws !== ws;
				if (!tokenOk && existingLive) {
					log(`untrusted register rejected: window ${windowId} already has a live connection.`);
					ws.close();
					return;
				}
				const previous = registerWindow(windowId, ws, tokenOk);
				log(`window registered: ${windowId} (trusted=${tokenOk}${previous ? ', reconnected' : ''})`);
				if (previous) {
					resendPendingFor(windowId);
				}
				// 顶替成功时关掉旧连接，避免僵尸连接残留（其后续消息因
				// findWindowByWs 查不到而被忽略）
				if (previous?.ws && previous.ws !== ws && previous.ws.readyState === previous.ws.OPEN) {
					try {
						previous.ws.close();
					}
					catch { /* already gone */ }
				}
				return;
			}

			case 'ping': {
				const windowId = findWindowByWs(ws);
				if (windowId) {
					windows.get(windowId).lastSeen = Date.now();
				}
				sendToClient(ws, { type: 'pong', id: msg.id, timestamp: Date.now() });
				return;
			}

			case 'pong': {
				const windowId = findWindowByWs(ws);
				if (windowId) {
					windows.get(windowId).lastSeen = Date.now();
				}
				return;
			}

			case 'result':
			case 'error': {
				const windowId = findWindowByWs(ws);
				if (windowId) {
					windows.get(windowId).lastSeen = Date.now();
				}
				settleResult(msg, windowId);
				break;
			}

			default:
				// 未知类型忽略（含扩展转发来的 bye 应答等）
				break;
		}
	});

	ws.on('close', () => {
		const windowId = findWindowByWs(ws);
		if (windowId) {
			log(`ws closed for window ${windowId}`);
			// 不立即删除窗口：等重连 register 同 windowId 触发补发。
			// 但挂着的连接句柄要失效——用标记位。
			const entry = windows.get(windowId);
			if (entry && entry.ws === ws) {
				entry.ws = null;
				entry.disconnectedAt = Date.now();
			}
		}
	});

	ws.on('error', () => { /* close 会跟着来 */ });
});

// 窗口心跳与摘除：每 PING_INTERVAL_MS 对所有窗口发 ping，
// WINDOW_SILENCE_LIMIT_MS 无入站消息的窗口摘除。
setInterval(() => {
	const now = Date.now();
	for (const [windowId, entry] of windows) {
		if (!entry.ws) {
			// 连接已断的窗口：超过静默上限就摘除，等待重连重建
			if (now - (entry.disconnectedAt ?? entry.lastSeen) > WINDOW_SILENCE_LIMIT_MS) {
				dropWindow(windowId, 'disconnected and silent');
			}
			continue;
		}
		if (now - entry.lastSeen > WINDOW_SILENCE_LIMIT_MS) {
			dropWindow(windowId, 'silence timeout');
			continue;
		}
		sendToClient(entry.ws, { type: 'ping', id: `hb-${Date.now()}`, timestamp: now });
	}
}, PING_INTERVAL_MS);

// ─── 请求下发与结果认领 ─────────────────────────────────────────────

function cacheResult(requestId, entry) {
	resultCache.set(requestId, entry);
	if (resultCache.size > RESULT_CACHE_MAX) {
		const overflow = resultCache.size - RESULT_CACHE_MAX;
		const oldest = Array.from(resultCache.keys()).slice(0, overflow);
		for (const id of oldest) {
			resultCache.delete(id);
		}
	}
}

function settleResult(msg, windowId) {
	if (!msg.id) {
		return;
	}
	const requestId = msg.id;
	const req = pending.get(requestId);
	// 归属校验：结果必须来自请求目标窗口的连接（windowId 由连接本身解析），
	// 防其他窗口/僵尸连接用 requestId 抢答或污染结果缓存
	if (req && req.windowId !== windowId) {
		log(`result ${requestId} from window ${windowId} mismatches pending target ${req.windowId}; ignored.`);
		return;
	}
	const entry = msg.type === 'result'
		? { type: 'result', result: msg.result !== undefined ? msg.result : null, at: Date.now(), windowId }
		: { type: 'error', error: typeof msg.error === 'string' ? msg.error : 'unknown error', at: Date.now(), windowId };
	cacheResult(requestId, entry);

	if (req) {
		clearTimeout(req.timer);
		pending.delete(requestId);
		if (entry.type === 'result') {
			req.resolve({ ok: true, result: entry.result, requestId, windowId });
		}
		else {
			req.resolve({ ok: false, error: entry.error, requestId, windowId });
		}
	}
	// 不在 pending：晚到的结果（超时后到达），已在缓存里，eda_read_result 可查
}

function settleTimeout(requestId) {
	const req = pending.get(requestId);
	if (!req) {
		return;
	}
	pending.delete(requestId);
	req.resolve({
		ok: false,
		error: `timeout after ${req.timeoutMs}ms`,
		requestId,
		windowId: req.windowId,
		timedOut: true,
	});
}

/** 解析目标窗口：显式指定 > 会话内已选 > 唯一窗口。 */
function resolveTargetWindow(explicitWindowId) {
	if (explicitWindowId) {
		const entry = windows.get(explicitWindowId);
		if (!entry || !entry.ws) {
			return { error: `window not connected: ${explicitWindowId}` };
		}
		return { windowId: explicitWindowId, entry };
	}
	if (activeWindowId && windows.get(activeWindowId)?.ws) {
		return { windowId: activeWindowId, entry: windows.get(activeWindowId) };
	}
	const alive = [...windows.entries()].filter(([, e]) => e.ws);
	if (alive.length === 1) {
		const [windowId, entry] = alive[0];
		activeWindowId = windowId;
		return { windowId, entry };
	}
	if (alive.length === 0) {
		return { error: 'no EDA window connected. Open the EDA client with the EDA MCP Bridge extension installed.' };
	}
	return {
		error: `multiple EDA windows connected (${alive.map(([id]) => id.slice(0, 8)).join(', ')}); call eda_select_window first or pass windowId.`,
	};
}

/**
 * 下发请求并等待结果。
 * @param kind 'execute' | 'tool'
 * @param payloadExtra { code } 或 { tool, args }
 * @param windowIdOrUndefined 目标窗口
 * @param timeoutMs 超时（execute 默认 30s 上限 120s；tool 固定 30s）
 */
function requestWindow(kind, payloadExtra, windowIdOrUndefined, timeoutMs) {
	const target = resolveTargetWindow(windowIdOrUndefined);
	if (target.error) {
		return Promise.resolve({ ok: false, error: target.error });
	}

	const requestId = crypto.randomUUID();
	const payload = { type: kind, id: requestId, ...payloadExtra, timestamp: Date.now() };

	return new Promise((resolve) => {
		const req = {
			windowId: target.windowId,
			trusted: target.entry.trusted === true,
			payload,
			ws: target.entry.ws,
			timeoutMs,
			resends: 0,
			resolve,
		};
		pending.set(requestId, req);
		req.timer = setTimeout(() => settleTimeout(requestId), timeoutMs);
		sendToClient(target.entry.ws, payload);
	});
}

// ─── MCP 工具面 ─────────────────────────────────────────────────────

function textResult(data, isError = false) {
	return {
		content: [{ type: 'text', text: JSON.stringify(data, null, 2) }],
		isError,
	};
}

const server = new McpServer({
	name: 'eda-mcp-bridge',
	version: '1.3.0',
});

server.registerTool('eda_status', {
	title: 'EDA Bridge Status',
	description: '查看与嘉立创EDA的桥接状态：连接的 EDA 窗口列表（含 windowId 与是否可信）、监听端口、协议版本、当前选中窗口。开始操作前先调用它确认连接。',
	inputSchema: {},
}, async () => {
	const list = [...windows.entries()].map(([windowId, e]) => ({
		windowId,
		trusted: e.trusted,
		connected: Boolean(e.ws),
		lastSeenAgeMs: e.ws ? Date.now() - e.lastSeen : null,
	}));
	return textResult({
		protocolVersion: PROTOCOL_VERSION,
		listenPort,
		windowCount: list.length,
		activeWindowId,
		windows: list,
	});
});

server.registerTool('eda_select_window', {
	title: 'Select EDA Window',
	description: '多窗口时选择后续操作的 EDA 窗口。单窗口时无需调用（自动选中）。先用 eda_status 查看 windowId 列表。',
	inputSchema: {
		windowId: z.string().describe('eda_status 返回的完整 windowId（UUID 格式）'),
	},
}, async ({ windowId }) => {
	const entry = windows.get(windowId);
	if (!entry || !entry.ws) {
		return textResult({ ok: false, error: `window not connected: ${windowId}` }, true);
	}
	activeWindowId = windowId;
	return textResult({ ok: true, activeWindowId: windowId });
});

server.registerTool('eda_tool', {
	title: 'EDA Typed Tool',
	description: '调用 EDA 扩展端的类型化工具（只读与写路径）。可用 tool：get_status、get_current_document、get_project_info、list_schematic_components（只读）；search_devices（搜索库器件并缓存）、place_device（放置器件到当前图页，uuid 须来自 search_devices）、get_device_pins（读器件引脚坐标）、draw_wire（画导线，点列恒水平/垂直）、place_netflag（放电源/地符号）、create_project（新建工程）、open_project（打开工程）、list_schematic_pages（列出图页）、open_schematic_page（打开图页）。写路径作用于当前焦点文档。',
	inputSchema: {
		tool: z.enum([
			'get_status',
			'get_current_document',
			'get_project_info',
			'list_schematic_components',
			'search_devices',
			'place_device',
			'get_device_pins',
			'draw_wire',
			'place_netflag',
			'create_project',
			'open_project',
			'list_schematic_pages',
			'open_schematic_page',
		]).describe('工具名'),
		args: z.record(z.string(), z.unknown()).optional().describe('工具参数（各工具 schema 见同名专用工具）'),
		windowId: z.string().optional().describe('目标窗口；单窗口时省略'),
	},
}, async ({ tool, args, windowId }) => {
	const res = await requestWindow('tool', { tool, args: args ?? {} }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	if (res.ok) {
		return textResult({ requestId: res.requestId, windowId: res.windowId, result: res.result });
	}
	return textResult({
		requestId: res.requestId ?? null,
		windowId: res.windowId ?? null,
		error: res.error,
	}, true);
});

server.registerTool('eda_run', {
	title: 'EDA Run Code',
	description: '在 EDA 扩展环境执行任意 async JS 代码（兜底通道，长尾操作用；优先用 eda_tool）。代码以 eda 为唯一入参（如：await eda.sys_Dialog.showInformationMessage("hi")）。默认 30 秒超时，上限 120 秒。⚠ 幂等边界：超时后重试会产生新请求 ID，扩展端防双执行机制不覆盖此场景——超时不代表未执行，勿盲目重试写操作。',
	inputSchema: {
		code: z.string().describe('要执行的 JS 代码体（可 await；eda 为全局入参）'),
		windowId: z.string().optional().describe('目标窗口；单窗口时省略'),
		timeoutMs: z.number().int().min(1000).max(REQUEST_TIMEOUT_MS_MAX).optional().describe('超时毫秒数（默认 30000，上限 120000）'),
	},
}, async ({ code, windowId, timeoutMs }) => {
	const effectiveTimeout = timeoutMs ?? REQUEST_TIMEOUT_MS_DEFAULT;
	const res = await requestWindow('execute', { code }, windowId, effectiveTimeout);
	if (res.ok) {
		return textResult({
			requestId: res.requestId,
			windowId: res.windowId,
			result: res.result,
			_idempotencyNote: 'journal 只保护 WS 重连补发同 UUID 的场景；你手动重试会生成新 requestId，若上次执行实际已生效可能重复执行。',
		});
	}

	// 超时或失败：如实告知结果未知，附结果认领路径（计划 58/109 条要求）
	return textResult({
		requestId: res.requestId ?? null,
		windowId: res.windowId ?? null,
		error: res.error,
		_status: res.timedOut ? 'timeout-result-unknown' : 'failed-before-or-during-execution',
		_warning: '超时不代表未执行：EDA 内的改动可能已真实发生。不要盲目重试写操作。可先用只读工具确认状态（eda_tool: get_project_info / list_schematic_components），或用 eda_read_result 以本 requestId 查询是否已有晚到结果。注意：若你重新发起请求，将产生新 requestId，扩展端不防此场景的双执行。',
	}, true);
});

server.registerTool('eda_read_result', {
	title: 'EDA Read Cached Result',
	description: '按 requestId 查询 Bridge 结果缓存（最近 256 条）。用于 eda_run 超时后认领晚到的执行结果，避免盲目重试。',
	inputSchema: {
		requestId: z.string().describe('eda_run / eda_tool 返回的 requestId（UUID）'),
	},
}, async ({ requestId }) => {
	const cached = resultCache.get(requestId);
	if (!cached) {
		return textResult({
			found: false,
			requestId,
			hint: '缓存未命中：结果尚未到达、已过期（TTL 后淘汰）或请求从未到达扩展。超时请求可稍后再查；仍无结果时按「结果未知」处理，勿盲目重试写操作。',
		});
	}
	return textResult({ found: true, requestId, ...cached });
});

// ─── 画图专用 MCP 工具（映射扩展端类型化写路径，v1.1.0）────────────────

server.registerTool('eda_search_devices', {
	title: 'EDA Search Devices',
	description: '在器件库搜索单个关键字，返回候选器件（uuid/name/符号/封装）。uuid 会缓存在扩展端，供 eda_place_device 直接使用。只搜索不放置。',
	inputSchema: {
		wd: z.string().min(1).max(256).describe('搜索关键字（如 NE555、RC0805FR-0768KL、0805 100nF）'),
		limit: z.number().int().min(1).max(10).optional().describe('返回条数（默认 5，上限 10）'),
		windowId: z.string().optional(),
	},
}, async ({ wd, limit, windowId }) => {
	const res = await requestWindow('tool', { tool: 'search_devices', args: { wd, limit } }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	return res.ok
		? textResult({ devices: res.result, requestId: res.requestId })
		: textResult({ error: res.error }, true);
});

server.registerTool('eda_place_device', {
	title: 'EDA Place Device',
	description: '在当前焦点原理图页放置器件（uuid 必须来自本次会话内的 eda_search_devices——搜索项对象缓存于扩展端）。放置后返回 primitiveId 与自动分配的位号。',
	inputSchema: {
		uuid: z.string().describe('eda_search_devices 返回的器件 uuid'),
		x: z.number().describe('画布 X 坐标'),
		y: z.number().describe('画布 Y 坐标'),
		rotation: z.number().optional().describe('旋转角度（0/90/180/270）'),
		mirror: z.boolean().optional().describe('是否镜像'),
		windowId: z.string().optional(),
	},
}, async ({ uuid, x, y, rotation, mirror, windowId }) => {
	const res = await requestWindow('tool', { tool: 'place_device', args: { uuid, x, y, rotation, mirror } }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	return res.ok
		? textResult({ requestId: res.requestId, result: res.result })
		: textResult({ error: res.error }, true);
});

server.registerTool('eda_get_device_pins', {
	title: 'EDA Get Device Pins',
	description: '读取已放置器件的全部引脚坐标（画布绝对坐标），用于计算导线端点。',
	inputSchema: {
		primitiveId: z.string().describe('eda_place_device 返回的 primitiveId'),
		windowId: z.string().optional(),
	},
}, async ({ primitiveId, windowId }) => {
	const res = await requestWindow('tool', { tool: 'get_device_pins', args: { primitiveId } }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	return res.ok
		? textResult({ pins: res.result, requestId: res.requestId })
		: textResult({ error: res.error }, true);
});

server.registerTool('eda_draw_wire', {
	title: 'EDA Draw Wire',
	description: '在当前焦点原理图页画导线。点列的每段必须水平或垂直（正交走线）；连通性取决于端点落在既有线段/引脚上（十字交叉不连通）。返回 WIRE 组 primitiveId。',
	inputSchema: {
		points: z.array(z.tuple([z.number(), z.number()])).min(2).describe('顶点列表 [[x1,y1],[x2,y2],...]，折线各段须水平或垂直'),
		net: z.string().optional().describe('追加的网络名（可选）'),
		windowId: z.string().optional(),
	},
}, async ({ points, net, windowId }) => {
	const res = await requestWindow('tool', { tool: 'draw_wire', args: { points, net } }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	return res.ok
		? textResult({ requestId: res.requestId, result: res.result })
		: textResult({ error: res.error }, true);
});

server.registerTool('eda_place_netflag', {
	title: 'EDA Place Net Flag',
	description: '放置电源/地符号。kind=Power（VCC 类）或 Ground/AnalogGround/ProtectGround。符号引脚落在导线/器件引脚上即命名该网络。',
	inputSchema: {
		kind: z.enum(['Power', 'Ground', 'AnalogGround', 'ProtectGround']).describe('符号类型'),
		net: z.string().min(1).describe('网络名（如 VCC、GND、+5V）'),
		x: z.number().describe('画布 X 坐标'),
		y: z.number().describe('画布 Y 坐标'),
		rotation: z.number().optional(),
		windowId: z.string().optional(),
	},
}, async ({ kind, net, x, y, rotation, windowId }) => {
	const res = await requestWindow('tool', { tool: 'place_netflag', args: { kind, net, x, y, rotation } }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	return res.ok
		? textResult({ requestId: res.requestId, result: res.result })
		: textResult({ error: res.error }, true);
});

server.registerTool('eda_create_project', {
	title: 'EDA Create Project',
	description: '新建一个独立工程（云端账号下创建在线工程）。不切换当前工程，需再调 eda_open_project 打开。',
	inputSchema: {
		name: z.string().min(1).max(64).describe('工程名（友好名）'),
		windowId: z.string().optional(),
	},
}, async ({ name, windowId }) => {
	const res = await requestWindow('tool', { tool: 'create_project', args: { name } }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	return res.ok
		? textResult({ requestId: res.requestId, result: res.result })
		: textResult({ error: res.error }, true);
});

server.registerTool('eda_open_project', {
	title: 'EDA Open Project',
	description: '打开指定工程并等待就绪（轮询确认）。打开后才能建图页/画图。',
	inputSchema: {
		uuid: z.string().describe('工程 uuid（eda_create_project 返回）'),
		windowId: z.string().optional(),
	},
}, async ({ uuid, windowId }) => {
	const res = await requestWindow('tool', { tool: 'open_project', args: { uuid } }, windowId, 120000);
	return res.ok
		? textResult({ requestId: res.requestId, result: res.result })
		: textResult({ error: res.error }, true);
});

server.registerTool('eda_list_schematic_pages', {
	title: 'EDA List Schematic Pages',
	description: '列出当前工程的全部原理图与图页（uuid/name），用于选择要打开的图页。',
	inputSchema: {
		windowId: z.string().optional(),
	},
}, async ({ windowId }) => {
	const res = await requestWindow('tool', { tool: 'list_schematic_pages', args: {} }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	return res.ok
		? textResult({ requestId: res.requestId, result: res.result })
		: textResult({ error: res.error }, true);
});

server.registerTool('eda_open_schematic_page', {
	title: 'EDA Open Schematic Page',
	description: '打开指定原理图图页并激活（等待渲染稳定后返回 documentType）。之后的放置/连线都作用于该图页。',
	inputSchema: {
		pageUuid: z.string().describe('图页 uuid（eda_list_schematic_pages 返回）'),
		windowId: z.string().optional(),
	},
}, async ({ pageUuid, windowId }) => {
	const res = await requestWindow('tool', { tool: 'open_schematic_page', args: { pageUuid } }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	return res.ok
		? textResult({ requestId: res.requestId, result: res.result })
		: textResult({ error: res.error }, true);
});

// ─── 画图操作工具（v1.2.0：modify/位号/删除/网表/渲染；内部走 execute 通道，扩展无需升级）──

server.registerTool('eda_move_device', {
	title: 'EDA Move Device',
	description: '移动已放置的器件/符号到新坐标。内部用 sch_PrimitiveComponent.modify（官方提交通道，setState 不落盘），移动后在同一请求内用全新 getAll 回读验证，未提交会返回 isError。注意：netflag 不支持 modify，移符号请用 eda_delete_netflag + eda_place_netflag 重放。',
	inputSchema: {
		primitiveId: z.string().describe('器件 primitiveId（eda_comps / eda_get_device_pins 相关返回）'),
		x: z.number().describe('新 x（栅格 10 对齐）'),
		y: z.number().describe('新 y（栅格 10 对齐；画布 y 向上）'),
		windowId: z.string().optional(),
	},
}, async ({ primitiveId, x, y, windowId }) => {
	const code = `
const pid = ${JSON.stringify(primitiveId)};
await eda.sch_PrimitiveComponent.modify(pid, { x: ${x}, y: ${y} });
const comps = await eda.sch_PrimitiveComponent.getAll(undefined, false);
const obj = (comps ?? []).find(c => String(c.getState_PrimitiveId() ?? '') === pid);
if (!obj) throw new Error('move verify: component not found');
return { x: obj.getState_X(), y: obj.getState_Y(), des: (obj.getState_Designator && obj.getState_Designator()) || '' };
`;
	const res = await requestWindow('execute', { code }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	if (!res.ok) {
		return textResult({ requestId: res.requestId ?? null, error: res.error }, true);
	}
	const pos = res.result;
	const committed = pos && Number(pos.x) === x && Number(pos.y) === y;
	return textResult({
		requestId: res.requestId,
		primitiveId,
		to: [x, y],
		readback: pos,
		committed,
		warning: committed ? null : 'modify 回读不符：可能未提交（缓存或版本差异），请用 eda_render_page 目检',
	}, !committed);
});

server.registerTool('eda_modify_designator', {
	title: 'EDA Modify Designator',
	description: '修改器件位号并持久化。setState_Designator 在 4.1.128 上不落盘，本工具按位置最近邻找到器件的 Designator 属性后用 sch_PrimitiveAttribute.modify（官方持久化路径），并在同一请求内回读复核。',
	inputSchema: {
		primitiveId: z.string().describe('器件 primitiveId'),
		value: z.string().min(1).describe('新位号，如 R1 / C2 / U1'),
		windowId: z.string().optional(),
	},
}, async ({ primitiveId, value, windowId }) => {
	const code = `
const pid = ${JSON.stringify(primitiveId)};
const comps = await eda.sch_PrimitiveComponent.getAll(undefined, false);
const obj = (comps ?? []).find(c => String(c.getState_PrimitiveId() ?? '') === pid);
if (!obj) throw new Error('component not found');
const attrs = await eda.sch_PrimitiveAttribute.getAll();
const arr = Array.isArray(attrs) ? attrs : (attrs && Array.isArray(attrs.list) ? attrs.list : []);
let best = null, bestD = Infinity;
for (const a of arr) {
	try {
		if ((a.getState_Key && a.getState_Key()) !== 'Designator') continue;
		const ax = a.getState_X ? a.getState_X() : null;
		const ay = a.getState_Y ? a.getState_Y() : null;
		if (ax == null || ay == null) continue;
		const d = Math.hypot(ax - obj.getState_X(), ay - obj.getState_Y());
		if (d < bestD) { bestD = d; best = a; }
	} catch (e) { /* 忽略非数值属性 */ }
}
if (!best || bestD > 150) throw new Error('Designator attribute not found near component (dist ' + Math.round(bestD) + ')');
const attrPid = String(best.getState_PrimitiveId());
const prev = (best.getState_Value && best.getState_Value()) || '';
await eda.sch_PrimitiveAttribute.modify(attrPid, { value: ${JSON.stringify(value)} });
const attrs2 = await eda.sch_PrimitiveAttribute.getAll();
const arr2 = Array.isArray(attrs2) ? attrs2 : (attrs2 && Array.isArray(attrs2.list) ? attrs2.list : []);
const a2 = arr2.find(x => String(x.getState_PrimitiveId() ?? '') === attrPid);
return { attrPid, prev, value: a2 ? ((a2.getState_Value && a2.getState_Value()) || null) : null };
`;
	const res = await requestWindow('execute', { code }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	if (!res.ok) {
		return textResult({ requestId: res.requestId ?? null, error: res.error }, true);
	}
	const r = res.result;
	const committed = r && r.value === value;
	return textResult({
		requestId: res.requestId,
		primitiveId,
		attrPid: r?.attrPid ?? null,
		prev: r?.prev ?? null,
		value,
		committed,
	}, !committed);
});

server.registerTool('eda_delete_wire', {
	title: 'EDA Delete Wire',
	description: '按 primitiveId 删除一根导线组（sch_PrimitiveWire.delete，逐个删；同组多段会整组删除）。改线几何 = 删旧 + eda_draw_wire 重画。',
	inputSchema: {
		primitiveId: z.string().describe('导线组 primitiveId'),
		windowId: z.string().optional(),
	},
}, async ({ primitiveId, windowId }) => {
	const res = await requestWindow('execute', { code: `return await eda.sch_PrimitiveWire.delete(${JSON.stringify(primitiveId)});` }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	return res.ok
		? textResult({ requestId: res.requestId, primitiveId, deleted: res.result })
		: textResult({ requestId: res.requestId ?? null, error: res.error }, true);
});

server.registerTool('eda_delete_netflag', {
	title: 'EDA Delete Netflag',
	description: '删除电源/地符号（netflag，component.delete 对 netflag 秒删）。⚠ 仅限 netflag：普通 R/C/U 器件 delete 会挂死扩展通道，严禁用于器件。',
	inputSchema: {
		primitiveId: z.string().describe('netflag primitiveId'),
		windowId: z.string().optional(),
	},
}, async ({ primitiveId, windowId }) => {
	const res = await requestWindow('execute', { code: `return await eda.sch_PrimitiveComponent.delete([${JSON.stringify(primitiveId)}]);` }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	return res.ok
		? textResult({ requestId: res.requestId, primitiveId, deleted: res.result })
		: textResult({ requestId: res.requestId ?? null, error: res.error }, true);
});

server.registerTool('eda_wire_nets', {
	title: 'EDA Wire Nets',
	description: '导线组网络普查：返回全部导线组的数量与按网络名的分布（如 {VCC:3, GND:3}）。用于布线后核对网表、发现误并或漏连。',
	inputSchema: {
		windowId: z.string().optional(),
	},
}, async ({ windowId }) => {
	const code = `
let raw = await (eda.sch_PrimitiveWire.getAll && eda.sch_PrimitiveWire.getAll());
const ws = Array.isArray(raw) ? raw : (raw && Array.isArray(raw.list) ? raw.list : (raw && Array.isArray(raw.wires) ? raw.wires : []));
const nets = {};
for (const w of ws) {
	const net = (w.getState_Net && w.getState_Net()) || '?';
	nets[net] = (nets[net] || 0) + 1;
}
return { wireGroups: ws.length, nets };
`;
	const res = await requestWindow('execute', { code }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
	return res.ok
		? textResult({ requestId: res.requestId, result: res.result })
		: textResult({ requestId: res.requestId ?? null, error: res.error }, true);
});

server.registerTool('eda_render_page', {
	title: 'EDA Render Page',
	description: '渲染当前原理图页为 PNG 并以图片内容返回（Claude 可直接目检）。不传区域时自动按全部器件包围盒外扩 80（注意画框类 0,0 原件会拉大范围，精确出图请显式传区域）。渲染有缓存：同一区域重复渲染可能返回旧图，偏移 1 单位可破。',
	inputSchema: {
		minX: z.number().optional(),
		minY: z.number().optional(),
		maxX: z.number().optional(),
		maxY: z.number().optional(),
		width: z.number().optional().describe('渲染宽度像素，默认 1400'),
		windowId: z.string().optional(),
	},
}, async ({ minX, minY, maxX, maxY, width, windowId }) => {
	let region = { minX, minY, maxX, maxY };
	if (minX === undefined || minY === undefined || maxX === undefined || maxY === undefined) {
		const bbox = await requestWindow('execute', { code: `
const comps = await eda.sch_PrimitiveComponent.getAll(undefined, false);
const pts = (comps ?? []).map(c => ({ x: c.getState_X ? c.getState_X() : null, y: c.getState_Y ? c.getState_Y() : null })).filter(p => p.x != null && p.y != null);
if (!pts.length) throw new Error('no components to bound');
return { minX: Math.min(...pts.map(p => p.x)) - 80, minY: Math.min(...pts.map(p => p.y)) - 80, maxX: Math.max(...pts.map(p => p.x)) + 80, maxY: Math.max(...pts.map(p => p.y)) + 80 };
` }, windowId, REQUEST_TIMEOUT_MS_DEFAULT);
		if (!bbox.ok) {
			return textResult({ requestId: bbox.requestId ?? null, error: bbox.error }, true);
		}
		region = bbox.result;
	}
	const w = Number.isFinite(Number(width)) ? Number(width) : 1400;
	const code = `
const f = await eda.sch_Document.renderRegion({
	projectId: (await eda.dmt_Project.getCurrentProjectInfo()).uuid,
	schematicName: 'Schematic1',
	pageName: 'P1',
	region: { minX: ${region.minX}, minY: ${region.minY}, maxX: ${region.maxX}, maxY: ${region.maxY} },
	format: 'png',
	width: ${w},
});
const file = f.value ?? f;
const buf = new Uint8Array(await file.arrayBuffer());
const B64 = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
let bits = '';
for (let i = 0; i < buf.length; i += 3) {
	const b0 = buf[i];
	const has1 = i + 1 < buf.length;
	const has2 = i + 2 < buf.length;
	const b1 = has1 ? buf[i + 1] : 0;
	const b2 = has2 ? buf[i + 2] : 0;
	bits += B64[b0 >> 2];
	bits += B64[((b0 & 3) << 4) | (b1 >> 4)];
	bits += has1 ? B64[((b1 & 15) << 2) | (b2 >> 6)] : '=';
	bits += has2 ? B64[b2 & 63] : '=';
}
return { size: buf.length, b64: bits };
`;
	const res = await requestWindow('execute', { code }, windowId, 120000);
	if (!res.ok) {
		return textResult({ requestId: res.requestId ?? null, error: res.error }, true);
	}
	return {
		content: [{
			type: 'image',
			data: res.result.b64,
			mimeType: 'image/png',
		}],
		isError: false,
	};
});

// ─── 生命周期 ───────────────────────────────────────────────────────

/**
 * 立即退出（SIGINT/启动失败）：删端口文件、通知扩展、关闭。
 */
function shutdown(reason) {
	if (shuttingDown) {
		return;
	}
	shuttingDown = true;
	log(`shutting down (${reason})`);
	try {
		// 通知扩展加速感知（扩展端忽略未知消息类型，不影响其退避逻辑）
		for (const [, entry] of windows) {
			if (entry.ws) {
				sendToClient(entry.ws, { type: 'bye', timestamp: Date.now() });
			}
		}
		removePortFile();
		wss.close();
		httpServer.close();
	}
	catch { /* best effort */ }
	// 给 WS 帧一个 flush 窗口再退出
	setTimeout(() => process.exit(0), 150);
}

/**
 * 会话结束（stdin 关闭/SIGTERM）：不立即退出——保持 WS 服务与扩展连接
 * GRACEFUL_EXIT_MS（默认 5 分钟），端口文件标记 active=false 并保留。
 * 期间新会话拉起的 Bridge 会接管（读文件发现 active=false、协商下一端口、
 * 覆写端口文件）；本进程每 TAKEOVER_CHECK_MS 检查一次，发现被接管立即让位；
 * 到点无人接管则自然退出。扩展在此期间连接不中断。
 */
function gracefulShutdown(reason) {
	if (shuttingDown) {
		return;
	}
	shuttingDown = true;
	log(`session ended (${reason}); staying alive for ${Math.round(GRACEFUL_EXIT_MS / 1000)}s with active=false, waiting for takeover or timeout.`);

	try {
		writePortFile(listenPort, false);
	}
	catch (err) {
		log(`failed to mark inactive: ${err.message}`);
		shutdown(reason);
		return;
	}

	// 被接管检测：端口文件的 pid 变成别人的 → 让位
	let deadlineTimer = null;
	const takeoverTimer = setInterval(() => {
		try {
			const info = JSON.parse(fs.readFileSync(portFilePaths()[0], 'utf-8'));
			if (info.pid !== process.pid) {
				log(`taken over by pid=${info.pid} (port=${info.port}), exiting now.`);
				clearInterval(takeoverTimer);
				clearTimeout(deadlineTimer);
				// 不删端口文件（接管者的），不通知扩展（它们的连接转向接管者）
				shuttingDown = true;
				wss.close();
				httpServer.close();
				setTimeout(() => process.exit(0), 150);
			}
		}
		catch {
			// 文件被删或暂不可读：接管者可能正在写，下个 tick 再看
		}
	}, TAKEOVER_CHECK_MS);

	// 无人接管：到点自然退出，释放端口与端口文件
	deadlineTimer = setTimeout(() => {
		clearInterval(takeoverTimer);
		log('graceful window elapsed, exiting.');
		shutdown('graceful-timeout');
	}, GRACEFUL_EXIT_MS);
}

// --standalone：自动化常驻模式（CLI / 脚本直连 HTTP 通道）——不把 stdin 关闭当退出信号，
// SIGTERM/SIGINT 立即退出（cli.mjs shutdown / Ctrl+C）。stdio MCP 模式行为不变（graceful + 接管）。
const STANDALONE = process.argv.includes('--standalone');
process.on('SIGINT', () => (STANDALONE ? shutdown('SIGINT') : gracefulShutdown('SIGINT')));
process.on('SIGTERM', () => (STANDALONE ? shutdown('SIGTERM') : gracefulShutdown('SIGTERM')));
if (STANDALONE) {
	log('standalone mode: stdin-end will NOT trigger shutdown; stop via cli.mjs shutdown (SIGTERM).');
}
else {
	// stdin 关闭 = Claude Code 会话结束（stdio MCP 的标准退出信号）
	process.stdin.on('end', () => gracefulShutdown('stdin-end'));
	process.stdin.on('close', () => gracefulShutdown('stdin-close'));
	process.stdin.resume();
}

// ─── 启动 ───────────────────────────────────────────────────────────

async function main() {
	const mode = checkSingleInstance();
	if (mode === 'takeover') {
		log('takeover mode: previous graceful instance will release 49620 momentarily.');
	}

	// 固定端口绑定（占用轮询等待接管让位；未知占用显性失败，绝不换端口）
	await listenFixed();
	listenPort = FIXED_PORT;
	writePortFile(listenPort);

	log(`ws server listening on ws://127.0.0.1:${listenPort}/eda (pid=${process.pid})`);
	log('waiting for EDA extension to connect...');

	await server.connect(new StdioServerTransport());
	log('mcp server connected over stdio.');
}

main().catch((err) => {
	log(`fatal: ${err.message}`);
	// 启动失败必须清掉端口文件（若已写），否则残留会误导下一次单实例探测
	removePortFile();
	process.exit(1);
});
