import { spawn } from 'node:child_process';
/**
 * G0 端到端冒烟测试（模拟 Claude Code + 模拟 EDA 扩展）v2
 * v2 修正：模拟器处理 tool 消息；补发路径在 pending 存续期间重连。
 */
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import WebSocket from 'ws';

const SERVER_DIR = 'C:/Users/Administrator/lceda-mcp-bridge/server';
const results = [];
function ok(name, pass, detail = '') {
	results.push({ name, pass, detail });
	console.log(`${pass ? 'PASS' : 'FAIL'}  ${name}${detail ? `  -- ${detail}` : ''}`);
}

const sleep = ms => new Promise(r => setTimeout(r, ms));

const proc = spawn('node', ['index.mjs'], { cwd: SERVER_DIR, stdio: ['pipe', 'pipe', 'pipe'] });
let mcpBuf = '';
const mcpWaiters = [];
proc.stdout.on('data', (d) => {
	mcpBuf += d.toString();
	let idx = mcpBuf.indexOf('\n');
	while (idx >= 0) {
		const line = mcpBuf.slice(0, idx).trim();
		mcpBuf = mcpBuf.slice(idx + 1);
		idx = mcpBuf.indexOf('\n');
		if (!line)
			continue;
		let msg;
		try {
			msg = JSON.parse(line);
		}
		catch {
			continue;
		}
		const w = mcpWaiters.shift();
		if (w)
			w(msg);
	}
});
proc.stderr.on('data', () => { /* bridge stderr 日志忽略 */ });

function mcpRequest(id, method, params) {
	return new Promise((resolve) => {
		mcpWaiters.push(resolve);
		proc.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`);
	});
}

let portFileToken = null;
let extPort = 49620;
/** 模拟扩展端 journal：id → 已执行（重放不执行） */
const executedIds = new Map();

/**
 * 创建模拟扩展连接。带完整语义：handshake 校验、register 带 token、
 * journal 按 id 回放（不二次执行）、tool 分发、慢执行模式。
 */
function extConnect(windowId, { slowCodes = [] } = {}) {
	return new Promise((resolve, reject) => {
		const ws = new WebSocket(`ws://127.0.0.1:${extPort}/eda`);
		const timer = setTimeout(() => reject(new Error('ext connect timeout')), 4000);
		ws.on('message', (data) => {
			const msg = JSON.parse(data.toString());
			if (msg.type === 'handshake') {
				clearTimeout(timer);
				if (msg.service !== 'easyeda-bridge') {
					reject(new Error('bad handshake'));
					return;
				}
				// 安全审查（H-1）后 handshake 不再携带 token；
				// tokenMatch 语义改为「handshake 未泄露 token」
				const tokenMatch = !('token' in msg);
				ws.send(JSON.stringify({ type: 'register', windowId, token: portFileToken, timestamp: Date.now() }));
				resolve({ ws, tokenMatch });
				return;
			}
			if (msg.type === 'execute') {
				const reply = (payload) => {
					if (ws.readyState === WebSocket.OPEN) {
						ws.send(JSON.stringify({ type: 'result', id: msg.id, result: payload }));
					}
				};
				// journal 回放：同 id 已执行过 → 直接回放缓存结果，不执行
				if (executedIds.has(msg.id)) {
					reply({ ...executedIds.get(msg.id), replayed: true });
					return;
				}
				const payload = { ran: true, code: msg.code, windowId };
				executedIds.set(msg.id, payload);
				if (slowCodes.some(c => msg.code.includes(c))) {
					setTimeout(() => reply(payload), 1200);
				}
				else {
					reply(payload);
				}
				return;
			}
			if (msg.type === 'tool') {
				const reply = (payload) => {
					if (ws.readyState === WebSocket.OPEN) {
						ws.send(JSON.stringify({ type: 'result', id: msg.id, result: payload }));
					}
				};
				if (executedIds.has(msg.id)) {
					reply({ ...executedIds.get(msg.id), replayed: true });
					return;
				}
				const payload = { tool: msg.tool, ran: true, edaVersion: '2.2.36-simulated', windowId };
				executedIds.set(msg.id, payload);
				reply(payload);
			}
		});
		ws.on('error', reject);
	});
}

try {
	// 轮询等端口文件（Bridge 冷启动可能超过 2.5s）
	let portFile = null;
	const bootDeadline = Date.now() + 15000;
	while (Date.now() < bootDeadline) {
		await sleep(500);
		try {
			portFile = JSON.parse(fs.readFileSync(path.join(os.homedir(), '.easyeda-bridge', 'port.json'), 'utf-8'));
			break;
		}
		catch {
			// 还没写好
		}
	}
	if (!portFile) {
		throw new Error('Bridge 15s 内未写端口文件');
	}
	portFileToken = portFile.token;
	extPort = portFile.port;
	ok('port file format', portFile.port === 49620 && /^[0-9a-f]{32}$/.test(portFile.token) && portFile.pid === proc.pid, JSON.stringify(portFile));
	// 安全修正（2026-12-13 审查 H-2）：Public 镜像已移除，不得再写入
	ok('public mirror removed (no token leak)', !fs.existsSync('C:/Users/Public/.easyeda-bridge/port.json'), 'C:/Users/Public/.easyeda-bridge/port.json must not exist');

	// 安全回归（H-1）：handshake 不得向匿名连接下发 token
	const hsMsg = await new Promise((resolve) => {
		const raw = new WebSocket(`ws://127.0.0.1:${extPort}/eda`);
		raw.on('message', (d) => {
			resolve(JSON.parse(d.toString()));
			raw.close();
		});
	});
	ok('handshake leaks no token', hsMsg.type === 'handshake' && !('token' in hsMsg), JSON.stringify(Object.keys(hsMsg)));

	const init = await mcpRequest(1, 'initialize', {
		protocolVersion: '2024-11-05',
		capabilities: {},
		clientInfo: { name: 'smoke-test', version: '0.0.1' },
	});
	ok('mcp initialize', init.result && init.result.serverInfo.name === 'eda-mcp-bridge', JSON.stringify(init.result?.serverInfo));
	proc.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' })}\n`);
	await sleep(200);

	const list = await mcpRequest(2, 'tools/list', {});
	const toolNames = (list.result?.tools ?? []).map(t => t.name);
	ok('tools/list', ['eda_status', 'eda_select_window', 'eda_tool', 'eda_run', 'eda_read_result'].every(n => toolNames.includes(n)), toolNames.join(','));

	const ext = await extConnect('11111111-1111-1111-1111-111111111111', { slowCodes: ['SLOW-EXEC'] });
	ok('ws handshake no token leak (ext side)', ext.tokenMatch, `handshake carries no token: ${ext.tokenMatch}`);
	await sleep(500);

	// 安全回归（H-1）：无鉴权连接不得顶替仍在线的窗口（防抢注 windowId 截获请求）
	await new Promise((resolve) => {
		const raw = new WebSocket(`ws://127.0.0.1:${extPort}/eda`);
		let closed = false;
		raw.on('close', () => {
			closed = true;
		});
		raw.on('message', (d) => {
			const m = JSON.parse(d.toString());
			if (m.type === 'handshake') {
				raw.send(JSON.stringify({ type: 'register', windowId: '11111111-1111-1111-1111-111111111111', timestamp: Date.now() }));
			}
		});
		setTimeout(() => {
			ok('untrusted register cannot hijack live window', closed, `attacker ws closed=${closed}`);
			try {
				raw.close();
			}
			catch { /* already gone */ }
			resolve();
		}, 1200);
	});
	const statusAfterHijack = await mcpRequest(900, 'tools/call', { name: 'eda_status', arguments: {} });
	const statusAfterHijackData = JSON.parse(statusAfterHijack.result.content[0].text);
	ok('real window survives hijack attempt', statusAfterHijackData.windows[0]?.connected === true, JSON.stringify(statusAfterHijackData.windows));

	const status = await mcpRequest(3, 'tools/call', { name: 'eda_status', arguments: {} });
	const statusData = JSON.parse(status.result.content[0].text);
	ok('eda_status window visible', statusData.windowCount === 1 && statusData.windows[0].trusted === true, JSON.stringify(statusData.windows));

	const toolRes = await mcpRequest(4, 'tools/call', { name: 'eda_tool', arguments: { tool: 'get_status' } });
	const toolData = JSON.parse(toolRes.result.content[0].text);
	ok('eda_tool get_status', toolData.result && toolData.result.edaVersion === '2.2.36-simulated', JSON.stringify(toolData.result));

	const runRes = await mcpRequest(5, 'tools/call', { name: 'eda_run', arguments: { code: 'return 40 + 2' } });
	const runData = JSON.parse(runRes.result.content[0].text);
	ok('eda_run roundtrip', runData.result && runData.result.ran === true && runData.requestId, JSON.stringify(runData.result));

	const readRes = await mcpRequest(6, 'tools/call', { name: 'eda_read_result', arguments: { requestId: runData.requestId } });
	const readData = JSON.parse(readRes.result.content[0].text);
	ok('eda_read_result cache hit', readData.found === true && readData.result.ran === true, JSON.stringify(readData));

	// ── journal 重连补发防双执行（补发发生在 pending 存续期间）──
	// 1) 下发慢执行（1200ms 后扩展回结果）
	const slowPromise = mcpRequest(7, 'tools/call', { name: 'eda_run', arguments: { code: 'return "SLOW-EXEC"', timeoutMs: 5000 } });
	await sleep(300); // 请求已下发、扩展开始慢执行、Bridge pending 挂着
	// 2) 断开 WS（结果无法送达）
	ext.ws.close();
	await sleep(100);
	// 3) 超时前重连同 windowId → Bridge register 触发补发（同 UUID）
	//    → 模拟扩展 journal 已有该 id → 回放 replayed（不二次执行）
	await extConnect('11111111-1111-1111-1111-111111111111', { slowCodes: ['SLOW-TIMEOUT'] });
	const slowRes = await slowPromise;
	const slowData = JSON.parse(slowRes.result.content[0].text);
	// 补发后 Bridge 应在超时前收到 replayed 结果 → ok:true 且 replayed:true
	ok('journal replay after reconnect resend', slowRes.result && slowData.result && slowData.result.replayed === true, JSON.stringify(slowData));

	// 4) 超时文案单独验证：慢执行（1200ms）+ timeoutMs 1100（schema 下限 1000）→ 必超时；之后结果晚到进缓存
	const timeoutRes = await mcpRequest(8, 'tools/call', { name: 'eda_run', arguments: { code: 'return "SLOW-TIMEOUT"', timeoutMs: 1100 } });
	const timeoutData = JSON.parse(timeoutRes.result.content[0].text);
	ok('eda_run timeout wording', timeoutRes.result?.isError === true && timeoutData._status === 'timeout-result-unknown' && timeoutData._warning.includes('超时'), JSON.stringify({ _status: timeoutData._status }));
	// 超时后扩展完成 → 结果进缓存 → eda_read_result 认领
	await sleep(1600);
	const claimRes = await mcpRequest(9, 'tools/call', { name: 'eda_read_result', arguments: { requestId: timeoutData.requestId } });
	const claimData = JSON.parse(claimRes.result.content[0].text);
	ok('late result claim via eda_read_result', claimData.found === true && claimData.result && claimData.result.ran === true, JSON.stringify(claimData));

	// 多窗口：第二个扩展
	await extConnect('22222222-2222-2222-2222-222222222222');
	await sleep(400);
	const status2 = await mcpRequest(10, 'tools/call', { name: 'eda_status', arguments: {} });
	const status2Data = JSON.parse(status2.result.content[0].text);
	ok('multi-window listed', status2Data.windowCount === 2, JSON.stringify(status2Data.windows.map(w => w.windowId.slice(0, 8))));

	const selRes = await mcpRequest(11, 'tools/call', { name: 'eda_select_window', arguments: { windowId: '22222222-2222-2222-2222-222222222222' } });
	const selData = JSON.parse(selRes.result.content[0].text);
	ok('eda_select_window', selData.ok === true && selData.activeWindowId === '22222222-2222-2222-2222-222222222222', JSON.stringify(selData));
	const runRes3 = await mcpRequest(12, 'tools/call', { name: 'eda_run', arguments: { code: 'return "win-check"' } });
	const runData3 = JSON.parse(runRes3.result.content[0].text);
	ok('execute routed to selected window', runData3.windowId === '22222222-2222-2222-2222-222222222222', JSON.stringify(runData3.windowId));

	// token 错误 → 断连
	const badWs = new WebSocket(`ws://127.0.0.1:${extPort}/eda`);
	await new Promise((resolve) => {
		badWs.once('open', () => {
			badWs.once('message', (data) => {
				const hs = JSON.parse(data.toString());
				if (hs.type === 'handshake') {
					badWs.send(JSON.stringify({ type: 'register', windowId: '33333333-3333-3333-3333-333333333333', token: 'deadbeefdeadbeefdeadbeefdeadbeef', timestamp: Date.now() }));
					resolve();
				}
			});
		});
	});
	await sleep(400);
	const badClosed = badWs.readyState === WebSocket.CLOSED || badWs.readyState === WebSocket.CLOSING;
	ok('token mismatch disconnect', badClosed, `readyState=${badWs.readyState}`);
	badWs.terminate();

	// 无 token register（扫描兜底）→ 接受但 trusted=false
	const ws4 = await (async () => {
		return new Promise((resolve, reject) => {
			const w = new WebSocket(`ws://127.0.0.1:${extPort}/eda`);
			w.on('message', (data) => {
				const hs = JSON.parse(data.toString());
				if (hs.type === 'handshake') {
					w.send(JSON.stringify({ type: 'register', windowId: '44444444-4444-4444-4444-444444444444', timestamp: Date.now() }));
					resolve(w);
				}
			});
			w.on('error', reject);
		});
	})();
	await sleep(400);
	const status3 = await mcpRequest(13, 'tools/call', { name: 'eda_status', arguments: {} });
	const status3Data = JSON.parse(status3.result.content[0].text);
	const w4 = status3Data.windows.find(w => w.windowId === '44444444-4444-4444-4444-444444444444');
	ok('fallback register accepted untrusted', w4 && w4.trusted === false, JSON.stringify(status3Data.windows.map(w => ({ id: w.windowId.slice(0, 8), trusted: w.trusted }))));
	ws4.close();

	// 关闭 stdin → graceful：端口文件保留（active=false），Bridge 存活
	proc.stdin.end();
	await sleep(1500);
	const gracefulFile = fs.existsSync(path.join(os.homedir(), '.easyeda-bridge', 'port.json'))
		? JSON.parse(fs.readFileSync(path.join(os.homedir(), '.easyeda-bridge', 'port.json'), 'utf-8'))
		: null;
	ok('stdin-end graceful keeps port file (active=false)', gracefulFile && gracefulFile.active === false && gracefulFile.pid === proc.pid, JSON.stringify(gracefulFile));

	// 新实例接管（固定端口方案）：上一实例 active=false → 第二个 Bridge
	// 覆写端口文件（pid=新）→ 旧实例让位释放 49620 → 新实例绑定同一端口
	const proc2 = spawn('node', ['index.mjs'], { cwd: SERVER_DIR, stdio: ['pipe', 'pipe', 'pipe'] });
	let takeoverPort = null;
	const t2Deadline = Date.now() + 20000;
	while (Date.now() < t2Deadline) {
		await sleep(500);
		try {
			const info = JSON.parse(fs.readFileSync(path.join(os.homedir(), '.easyeda-bridge', 'port.json'), 'utf-8'));
			if (info.pid === proc2.pid && info.port === 49620) {
				takeoverPort = info.port;
				break;
			}
		}
		catch { /* 等待接管者写文件 */ }
	}
	ok('second instance takes over (same fixed port 49620)', takeoverPort === 49620, takeoverPort ? `port=${takeoverPort} pid=${proc2.pid}` : 'timeout');
	// 旧实例让位退出（takeover 检测器 5s 周期，10s 足够）
	const oldExitDeadline = Date.now() + 10000;
	while (Date.now() < oldExitDeadline && proc.exitCode === null) {
		await sleep(300);
	}
	ok('graceful peer exits after takeover (released 49620)', proc.exitCode !== null, `oldExitCode=${proc.exitCode}`);

	// 接管实例 HTTP 通道可用（绑定完成可能晚于端口文件写入，轮询重试）
	let takeoverStatus = null;
	for (let i = 0; i < 20 && takeoverStatus?.ok !== true; i++) {
		await sleep(500);
		try {
			const info2 = JSON.parse(fs.readFileSync(path.join(os.homedir(), '.easyeda-bridge', 'port.json'), 'utf-8'));
			const res2 = await fetch(`http://127.0.0.1:${info2.port}/api/status`, { headers: { 'x-bridge-token': info2.token } });
			takeoverStatus = await res2.json();
		}
		catch { /* 通道未就绪，下轮重试 */ }
	}
	ok('takeover instance serves HTTP status', takeoverStatus?.ok === true && takeoverStatus?.port === 49620, JSON.stringify(takeoverStatus));

	// 安全回归（固定端口方案）：未知进程占用 49620 → 显性失败退出，绝不静默换端口
	proc2.stdin.end();
	await sleep(1500);
	try {
		proc2.kill('SIGKILL');
	}
	catch {}
	const occupier = net.createServer();
	await new Promise(resolve => occupier.listen(49620, '127.0.0.1', resolve));
	const proc3 = spawn('node', ['index.mjs'], { cwd: SERVER_DIR, stdio: ['pipe', 'pipe', 'pipe'] });
	let stderr3 = '';
	proc3.stderr.on('data', (d) => {
		stderr3 += d.toString();
	});
	const exit3 = await new Promise((resolve) => {
		const t = setTimeout(() => resolve(null), 40000);
		proc3.on('exit', (code) => {
			clearTimeout(t);
			resolve(code);
		});
	});
	ok('unknown port occupier causes explicit fatal (no scan fallback)', exit3 === 3 && /occupied by unknown process/.test(stderr3), `exit=${exit3}, stderr tail=${stderr3.trim().split('\n').slice(-2).join(' | ').slice(0, 160)}`);
	try {
		occupier.close();
	}
	catch {}

	// 接管实例 graceful 状态验证（在 occupier 测试之前 proc2 已结束，检查其遗留文件）
	const finalFile = fs.existsSync(path.join(os.homedir(), '.easyeda-bridge', 'port.json'))
		? JSON.parse(fs.readFileSync(path.join(os.homedir(), '.easyeda-bridge', 'port.json'), 'utf-8'))
		: null;
	ok('takeover instance graceful state written', finalFile === null || finalFile.active === false, JSON.stringify(finalFile));
}
catch (err) {
	ok('unexpected error', false, err.message);
}
finally {
	try {
		proc.kill('SIGKILL');
	}
	catch {}
	try {
		fs.rmSync(path.join(os.homedir(), '.easyeda-bridge', 'port.json'), { force: true });
	}
	catch {}
}

const failed = results.filter(r => !r.pass);
console.log(`\n==== ${results.length - failed.length}/${results.length} passed ====`);
process.exit(failed.length ? 1 : 0);
