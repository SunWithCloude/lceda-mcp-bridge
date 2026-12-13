#!/usr/bin/env node
/**
 * 真机端到端验证（需 EDA 客户端运行 + 扩展已安装）。
 *
 * 覆盖：
 *   1. 固定端口语义：Bridge 绑 49620，端口文件 port === 49620
 *   2. 扩展自动连入（v1.1.4：只连 49620，无扫描）
 *   3. 只读工具链（HTTP 直连 /api/tool）：get_status / get_current_document /
 *      get_project_info / list_schematic_components
 *   4. 真机接管全链：A graceful → B 覆写端口文件 → A 让位 → B 绑同端口 →
 *      扩展无感切到 B
 *
 * 全程只读，不碰任何写路径。用法：node test-real.mjs [--timeout 90]
 */
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const SERVER_DIR = path.dirname(new URL(import.meta.url).pathname.replace(/^\/([A-Z]:)/, '$1'));
const PF = path.join(os.homedir(), '.easyeda-bridge', 'port.json');
const sleep = ms => new Promise(r => setTimeout(r, ms));
const timeoutSec = Number(process.argv.includes('--timeout') ? process.argv[process.argv.indexOf('--timeout') + 1] : 90);

const results = [];
function ok(name, pass, detail = '') {
	results.push({ name, pass });
	console.log(`${pass ? 'PASS' : 'FAIL'}  ${name}${detail ? `  -- ${detail}` : ''}`);
}

async function readPF() {
	try {
		return JSON.parse(fs.readFileSync(PF, 'utf-8'));
	}
	catch {
		return null;
	}
}

async function api(port, token, pathname, body) {
	const res = await fetch(`http://127.0.0.1:${port}${pathname}`, body
		? { method: 'POST', headers: { 'x-bridge-token': token, 'content-type': 'application/json' }, body: JSON.stringify(body) }
		: { headers: { 'x-bridge-token': token } });
	return res.json();
}

async function apiTool(pf, tool, args = {}, timeoutMs = 30000) {
	return api(pf.port, pf.token, '/api/tool', { kind: 'tool', tool, args, timeoutMs });
}

const connectedWindow = st => (st?.windows ?? []).find(w => w.connected) ?? null;

console.log(`=== 真机验证开始 ${new Date().toLocaleTimeString()} ===`);

// ── 0. 清场 ──
const stale = await readPF();
if (stale?.pid) {
	try {
		process.kill(stale.pid, 'SIGKILL');
		console.log(`cleaned stale bridge pid=${stale.pid}`);
	}
	catch { /* 已死 */ }
	await sleep(500);
}
try {
	fs.rmSync(PF, { force: true });
}
catch {}
try {
	fs.rmSync(path.join('C:', 'Users', 'Public', '.easyeda-bridge', 'port.json'), { force: true });
}
catch {}

try {
	// ── 1. Bridge A 启动 + 固定端口 ──
	console.log('[1] 启动 Bridge A ...');
	const a = spawn('node', ['index.mjs'], { cwd: SERVER_DIR, stdio: ['pipe', 'pipe', 'pipe'] });
	a.stderr.on('data', () => {}); // 静音，关键日志走端口文件与 HTTP 验证

	let pf = null;
	for (let i = 0; i < 40; i++) {
		await sleep(300);
		pf = await readPF();
		if (pf?.pid === a.pid)
			break;
	}
	ok('bridge A started, port file written', pf?.pid === a.pid, JSON.stringify(pf));
	ok('fixed port 49620', pf?.port === 49620, `port=${pf?.port}`);

	// ── 2. 等扩展连入（v1.1.4 只连 49620）──
	console.log('[2] 等待扩展连入（EDA 重启后首次连接 + 退避周期，最长 90s）...');
	let st = null;
	const deadline = Date.now() + Math.min(timeoutSec, 90) * 1000;
	while (Date.now() < deadline) {
		await sleep(1500);
		pf = await readPF();
		if (!pf || pf.pid !== a.pid)
			continue;
		st = await api(pf.port, pf.token, '/api/status').catch(() => null);
		if (connectedWindow(st)) {
			break;
		}
	}
	const win = connectedWindow(st);
	ok('extension connected to fixed port', Boolean(win), win ? JSON.stringify(win) : `timeout — EDA 是否在运行？扩展是否 v1.1.4？检查 EDA 进程与扩展管理器`);
	if (!win) {
		throw new Error('extension did not connect; aborting further steps');
	}
	ok('trusted=false expected on 4.1.128 (scan fallback)', win.trusted === false, `trusted=${win.trusted}`);

	// ── 3. 只读工具链 ──
	console.log('[3] 只读工具链 ...');
	const gs = await apiTool(pf, 'get_status');
	ok('get_status', gs.ok === true && gs.result?.edaVersion, JSON.stringify(gs.result ?? gs.error));

	const doc = await apiTool(pf, 'get_current_document');
	ok('get_current_document', doc.ok === true, JSON.stringify(doc.result ?? doc.error));

	const proj = await apiTool(pf, 'get_project_info');
	const projOk = proj.ok === true;
	ok('get_project_info', projOk, projOk ? `project=${proj.result?.currentProject?.name ?? proj.result?.name ?? JSON.stringify(proj.result).slice(0, 120)}` : JSON.stringify(proj.error));

	const comps = await apiTool(pf, 'list_schematic_components', {}, 45000);
	const compsOk = comps.ok === true;
	ok('list_schematic_components', compsOk, compsOk
		? `${(Array.isArray(comps.result) ? comps.result : comps.result?.components ?? []).length} primitives`
		: JSON.stringify(comps.error).slice(0, 160));

	// ── 4. 真机接管：A graceful → B 接管同端口 → 扩展跟随 ──
	console.log('[4] 接管测试：A graceful → B 接管 ...');
	const winBefore = connectedWindow(await api(pf.port, pf.token, '/api/status').catch(() => null));
	a.stdin.end(); // graceful：active=false，保持连接 5 分钟
	await sleep(1200);

	const pfMid = await readPF();
	ok('A graceful marked active=false', pfMid?.active === false && pfMid?.pid === a.pid, JSON.stringify(pfMid));
	const winDuring = connectedWindow(await api(pfMid.port, pfMid.token, '/api/status').catch(() => null));
	ok('extension still connected during graceful', Boolean(winDuring), winDuring ? `sameWindow=${winDuring.windowId === winBefore?.windowId}` : 'lost');

	const b = spawn('node', ['index.mjs'], { cwd: SERVER_DIR, stdio: ['pipe', 'pipe', 'pipe'] });
	b.stderr.on('data', () => {});

	// B 接管：端口文件 pid 变为 B + HTTP 可用（绑定完成）
	let pfB = null;
	const tDeadline = Date.now() + 20000;
	while (Date.now() < tDeadline) {
		await sleep(400);
		const info = await readPF();
		if (info?.pid === b.pid && info.port === 49620) {
			const s = await api(info.port, info.token, '/api/status').catch(() => null);
			if (s?.ok) {
				pfB = info;
				break;
			}
		}
	}
	ok('B took over same fixed port 49620', Boolean(pfB), pfB ? `pid=${b.pid}` : 'timeout');
	const oldExitDeadline = Date.now() + 10000;
	while (Date.now() < oldExitDeadline && a.exitCode === null) {
		await sleep(300);
	}
	ok('A released port (exit 0)', a.exitCode === 0, `exitCode=${a.exitCode}`);

	// 扩展跟随到 B（掉线重连 + 退避，最长 90s）
	console.log('[5] 等扩展跟随到 B ...');
	let winB = null;
	const fDeadline = Date.now() + 90000;
	while (Date.now() < fDeadline) {
		await sleep(1500);
		const cur = await readPF();
		if (!cur || cur.pid !== b.pid)
			continue;
		const s2 = await api(cur.port, cur.token, '/api/status').catch(() => null);
		winB = connectedWindow(s2);
		if (winB) {
			break;
		}
	}
	ok('extension seamlessly followed to B', Boolean(winB), winB ? JSON.stringify(winB) : 'timeout — 扩展重连退避最长 30s，可稍后手动 node cli.mjs status 确认');

	// ── 6. 清理 ──
	b.stdin.end();
	await sleep(1200);
	try {
		b.kill('SIGKILL');
	}
	catch {}
	try {
		fs.rmSync(PF, { force: true });
	}
	catch {}
}
catch (err) {
	ok('unexpected error', false, String(err?.message ?? err));
	try {
		fs.rmSync(PF, { force: true });
	}
	catch {}
}

const failed = results.filter(r => !r.pass);
console.log(`\n==== ${results.length - failed.length}/${results.length} passed ====`);
process.exit(failed.length ? 1 : 0);
