#!/usr/bin/env node
import { Buffer } from 'node:buffer';
// Bridge CLI — 常驻 Bridge 的参数化命令行客户端（取代一次性 .mjs 脚本）
// 任何 shell（bash / PowerShell / cmd）都可带参数调用：
//   node cli.mjs status
//   node cli.mjs wait [--timeout 90]
//   node cli.mjs call <tool> [argsJSON] [--timeout 60000] [--window <id>]
//   node cli.mjs run "<code>" [--timeout 60000] [--window <id>]
//   node cli.mjs run -f <codeFile.mjs> [--timeout 60000]
// 画图操作（全部走类型化通道，验证后才返回）：
//   node cli.mjs comps                          图元普查（pid/位号/坐标）
//   node cli.mjs move <pid> <x> <y>             移动器件（modify，回读验证）
//   node cli.mjs des <pid> <value>              改位号（attribute.modify，持久化）
//   node cli.mjs wire <net> <x1> <y1> <x2> <y2> [...]   画导线（可多点正交）
//   node cli.mjs wire-del <pid>                 删导线
//   node cli.mjs flag <Power|Ground> <net> <x> <y>      放电源/地符号（pin=放置点）
//   node cli.mjs flag-del <pid>                 删符号（netflag 可删；R/C/U 勿用）
//   node cli.mjs pins <pid>                     读器件引脚坐标
//   node cli.mjs nets                           导线组网络普查
//   node cli.mjs render [out.png] [minX minY maxX maxY] 渲染（缺省自动包围盒）
// 输出：JSON envelope（stdout）；退出码 0=ok 2=失败 1=用法错误
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const USAGE = `用法:
  node cli.mjs status
  node cli.mjs wait [--timeout 90]
  node cli.mjs call <tool> [argsJSON] [--timeout 60000] [--window <id>]
  node cli.mjs run "<code>" [--timeout 60000]
  node cli.mjs run -f <codeFile> [--timeout 60000]
  node cli.mjs comps
  node cli.mjs move <pid> <x> <y>
  node cli.mjs des <pid> <value>
  node cli.mjs wire <net> <x1> <y1> <x2> <y2> [...pairs]
  node cli.mjs wire-del <pid>
  node cli.mjs flag <Power|Ground|AnalogGround|ProtectGround> <net> <x> <y>
  node cli.mjs flag-del <pid>
  node cli.mjs pins <pid>
  node cli.mjs nets
  node cli.mjs render [out.png] [minX minY maxX maxY]
示例:
  node cli.mjs move 91cbada20e4e1fd1 1430 1290
  node cli.mjs wire DIS 1350 1310 1430 1310
  node cli.mjs flag Power VCC 1430 1390
  node cli.mjs render out.png 1090 1040 1560 1560`;

function readPortFile() {
	// Bridge 自安全审查（2026-12-13）起只写主位置；Public 镜像已废弃
	for (const p of [path.join(os.homedir(), '.easyeda-bridge', 'port.json')]) {
		try {
			const info = JSON.parse(fs.readFileSync(p, 'utf-8'));
			if (Number.isInteger(info.port) && typeof info.token === 'string') {
				return info;
			}
		}
		catch { /* 试下一个候选 */ }
	}
	throw new Error('no valid port file — Bridge 未运行');
}

function parseArgs(argv) {
	const opts = { timeout: 60, window: undefined, file: undefined };
	const pos = [];
	for (let i = 0; i < argv.length; i++) {
		const a = argv[i];
		if (a === '--timeout') {
			opts.timeout = Number(argv[++i]);
		}
		else if (a === '--window') {
			opts.window = argv[++i];
		}
		else if (a === '-f') {
			opts.file = argv[++i];
		}
		else {
			pos.push(a);
		}
	}
	return { opts, pos };
}

const { opts, pos } = parseArgs(process.argv.slice(2));
const cmd = pos[0];
if (!cmd || cmd === 'help' || cmd === '--help') {
	console.log(USAGE);
	process.exit(1);
}

const portInfo = readPortFile();
const BASE = `http://127.0.0.1:${portInfo.port}`;
const H = { 'x-bridge-token': portInfo.token, 'content-type': 'application/json' };

async function post(body) {
	const res = await fetch(`${BASE}/api/tool`, { method: 'POST', headers: H, body: JSON.stringify(body) });
	const text = await res.text();
	try {
		return JSON.parse(text);
	}
	catch {
		throw new Error(`HTTP ${res.status}: ${text.slice(0, 200)}`);
	}
}
async function tool(name, args = {}, timeoutSec = opts.timeout) {
	const data = await post({ kind: 'tool', tool: name, args, timeoutMs: timeoutSec * 1000, windowId: opts.window });
	if (!data.ok) {
		throw new Error(data.error ?? 'tool failed');
	}
	return data.result;
}
async function run(code, timeoutSec = opts.timeout) {
	const data = await post({ kind: 'run', code, timeoutMs: timeoutSec * 1000, windowId: opts.window });
	if (!data.ok) {
		throw new Error(data.error ?? 'run failed');
	}
	return data.result;
}
function out(payload) {
	console.log(JSON.stringify(payload, null, 2));
	process.exit(payload.ok === false ? 2 : 0);
}
const fail = error => out({ ok: false, error });
function num(v, name) {
	const n = Number(v);
	if (!Number.isFinite(n)) {
		throw new TypeError(`${name} 需为数字: ${v}`);
	}
	return n;
}

async function main() {
	if (cmd === 'status') {
		// token 走 header（安全审查：query 形式会进日志且易被跨站构造）
		const res = await fetch(`${BASE}/api/status`, { headers: H });
		const data = await res.json();
		out(data);
	}
	if (cmd === 'wait') {
		const deadline = Date.now() + opts.timeout * 1000;
		while (Date.now() < deadline) {
			const s = await fetch(`${BASE}/api/status`, { headers: H }).then(r => r.json()).catch(() => null);
			const w = s?.windows?.find(x => x.connected);
			if (w) {
				out({ ok: true, window: w });
			}
			await new Promise(r => setTimeout(r, 3000));
		}
		fail(`no EDA window within ${opts.timeout}s`);
	}
	if (cmd === 'shutdown') {
		try {
			process.kill(portInfo.pid, 'SIGTERM');
			out({ ok: true, pid: portInfo.pid, signal: 'SIGTERM', note: 'Bridge 走完整清理：删端口文件、通知扩展、关 WS' });
		}
		catch (e) {
			fail(String(e?.message ?? e));
		}
	}
	if (cmd === 'call') {
		const toolName = pos[1];
		if (!toolName) {
			console.log(USAGE);
			process.exit(1);
		}
		let args = {};
		if (pos[2]) {
			try {
				args = JSON.parse(pos[2]);
			}
			catch (e) {
				console.error(`argsJSON 解析失败: ${e.message}`);
				process.exit(1);
			}
		}
		out(await tool(toolName, args));
	}
	if (cmd === 'run') {
		let code = '';
		if (opts.file) {
			code = fs.readFileSync(opts.file, 'utf-8');
		}
		else if (pos[1]) {
			code = pos[1];
		}
		else {
			console.log(USAGE);
			process.exit(1);
		}
		out(await run(code));
	}
	if (cmd === 'comps') {
		const r = await run(`
const comps = await eda.sch_PrimitiveComponent.getAll(undefined, false);
return (comps ?? []).map(c => ({
	pid: String(c.getState_PrimitiveId() ?? ''),
	des: (c.getState_Designator && c.getState_Designator()) || '',
	x: (c.getState_X && c.getState_X()) ?? null,
	y: (c.getState_Y && c.getState_Y()) ?? null,
	rot: (c.getState_Rotation && c.getState_Rotation()) ?? null,
}));
`);
		out({ ok: true, count: r.length, comps: r });
	}
	if (cmd === 'move') {
		const [pid, xs, ys] = [pos[1], num(pos[2], 'x'), num(pos[3], 'y')];
		if (!pid || xs === undefined || ys === undefined) {
			console.log(USAGE);
			process.exit(1);
		}
		await run(`await eda.sch_PrimitiveComponent.modify(${JSON.stringify(pid)}, { x: ${xs}, y: ${ys} }); return 'ok';`);
		// 全新请求回读验证提交（不信任内存值）
		const pos2 = await run(`
const comps = await eda.sch_PrimitiveComponent.getAll(undefined, false);
const obj = (comps ?? []).find(c => String(c.getState_PrimitiveId() ?? '') === ${JSON.stringify(pid)});
return obj ? { x: obj.getState_X(), y: obj.getState_Y(), des: (obj.getState_Designator && obj.getState_Designator()) || '' } : null;
`);
		if (!pos2 || pos2.x !== xs || pos2.y !== ys) {
			fail({ step: 'verify', pid, expected: [xs, ys], got: pos2, note: 'modify 未提交（读回不符）' });
		}
		out({ ok: true, pid, to: [xs, ys], des: pos2.des });
	}
	if (cmd === 'des') {
		const [pid, value] = [pos[1], pos[2]];
		if (!pid || !value) {
			console.log(USAGE);
			process.exit(1);
		}
		// 找到该器件的 Designator 属性（按位置最近邻），attribute.modify 才持久化
		const match = await run(`
const comps = await eda.sch_PrimitiveComponent.getAll(undefined, false);
const obj = (comps ?? []).find(c => String(c.getState_PrimitiveId() ?? '') === ${JSON.stringify(pid)});
if (!obj) return null;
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
		if (d < bestD) { bestD = d; best = { pid: String(a.getState_PrimitiveId() ?? ''), value: a.getState_Value && a.getState_Value() }; }
	} catch (e) { /* 忽略 */ }
}
return best && bestD < 150 ? { ...best, dist: Math.round(bestD) } : null;
`);
		if (!match) {
			fail({ step: 'find-attr', pid, note: '150 单位内未找到 Designator 属性' });
		}
		await run(`await eda.sch_PrimitiveAttribute.modify(${JSON.stringify(match.pid)}, { value: ${JSON.stringify(value)} }); return 'ok';`);
		const verify = await run(`
const attrs = await eda.sch_PrimitiveAttribute.getAll();
const arr = Array.isArray(attrs) ? attrs : (attrs && Array.isArray(attrs.list) ? attrs.list : []);
const a = arr.find(x => String(x.getState_PrimitiveId() ?? '') === ${JSON.stringify(match.pid)});
return a ? (a.getState_Value && a.getState_Value()) : null;
`);
		if (verify !== value) {
			fail({ step: 'verify', pid, attrPid: match.pid, expected: value, got: verify });
		}
		out({ ok: true, pid, attrPid: match.pid, prev: match.value, value, dist: match.dist });
	}
	if (cmd === 'wire') {
		const net = pos[1];
		const rest = pos.slice(2).map(v => Number(v));
		if (!net || rest.length < 4 || rest.some(v => !Number.isFinite(v)) || rest.length % 2 !== 0) {
			console.log(USAGE);
			process.exit(1);
		}
		const points = [];
		for (let i = 0; i < rest.length; i += 2) {
			points.push([rest[i], rest[i + 1]]);
		}
		const r = await tool('draw_wire', { points, net });
		out({ ok: true, net, points, primitiveId: r.primitiveId });
	}
	if (cmd === 'wire-del') {
		const pid = pos[1];
		if (!pid) {
			console.log(USAGE);
			process.exit(1);
		}
		const r = await run(`return await eda.sch_PrimitiveWire.delete(${JSON.stringify(pid)});`, 30);
		out({ ok: true, pid, deleted: r });
	}
	if (cmd === 'flag') {
		const [kind, net, xs, ys] = [pos[1], pos[2], num(pos[3], 'x'), num(pos[4], 'y')];
		if (!kind || !net || xs === undefined || ys === undefined) {
			console.log(USAGE);
			process.exit(1);
		}
		const r = await run(`
const f = await eda.sch_PrimitiveComponent.createNetFlag(${JSON.stringify(kind)}, ${JSON.stringify(net)}, ${xs}, ${ys});
const pid = (f && f.getState_PrimitiveId && String(f.getState_PrimitiveId())) || null;
let pin = null;
try {
	const pins = await eda.sch_PrimitiveComponent.getAllPinsByPrimitiveId(pid);
	const p0 = (pins ?? []).find(p => p.x != null);
	if (p0) pin = { x: Math.round(p0.x), y: Math.round(p0.y) };
} catch (e) { /* 引脚读不到时留空 */ }
return { pid, pin };
`, 120);
		const onTarget = r.pin && r.pin.x === xs && r.pin.y === ys;
		out({ ok: true, pid: r.pid, placed: [xs, ys], pin: r.pin, pinOnTarget: onTarget, note: onTarget ? '引脚精确落点' : '引脚偏离放置点（可能压到别的对象）' });
	}
	if (cmd === 'flag-del') {
		const pid = pos[1];
		if (!pid) {
			console.log(USAGE);
			process.exit(1);
		}
		const r = await run(`return await eda.sch_PrimitiveComponent.delete([${JSON.stringify(pid)}]);`, 30);
		out({ ok: true, pid, deleted: r, note: '仅 netflag 可删；普通 R/C/U 器件 delete 会挂死' });
	}
	if (cmd === 'pins') {
		const pid = pos[1];
		if (!pid) {
			console.log(USAGE);
			process.exit(1);
		}
		out({ ok: true, pid, pins: await tool('get_device_pins', { primitiveId: pid }) });
	}
	if (cmd === 'nets') {
		const r = await run(`
let raw = await (eda.sch_PrimitiveWire.getAll && eda.sch_PrimitiveWire.getAll());
const ws = Array.isArray(raw) ? raw : (raw && Array.isArray(raw.list) ? raw.list : (raw && Array.isArray(raw.wires) ? raw.wires : []));
const nets = {};
for (const w of ws) {
	const net = (w.getState_Net && w.getState_Net()) || '?';
	nets[net] = (nets[net] || 0) + 1;
}
return { wireGroups: ws.length, nets };
`);
		out({ ok: true, ...r });
	}
	if (cmd === 'render') {
		const outFile = pos[1] ?? `C:/Users/Administrator/AppData/Local/Temp/eda-render-${Date.now()}.png`;
		let minX, minY, maxX, maxY;
		if (pos[2] !== undefined) {
			[minX, minY, maxX, maxY] = [num(pos[2], 'minX'), num(pos[3], 'minY'), num(pos[4], 'maxX'), num(pos[5], 'maxY')];
		}
		else {
			// 自动包围盒：全部器件（含符号）外扩 80
			const comps = await run(`
const comps = await eda.sch_PrimitiveComponent.getAll(undefined, false);
return (comps ?? []).map(c => ({ x: c.getState_X ? c.getState_X() : null, y: c.getState_Y ? c.getState_Y() : null })).filter(p => p.x != null && p.y != null);
`);
			if (!comps.length) {
				fail('no components to bound');
			}
			const xs = comps.map(p => p.x);
			const ys = comps.map(p => p.y);
			minX = Math.min(...xs) - 80;
			minY = Math.min(...ys) - 80;
			maxX = Math.max(...xs) + 80;
			maxY = Math.max(...ys) + 80;
		}
		const r = await run(`
const f = await eda.sch_Document.renderRegion({
	projectId: (await eda.dmt_Project.getCurrentProjectInfo()).uuid,
	schematicName: 'Schematic1',
	pageName: 'P1',
	region: { minX: ${minX}, minY: ${minY}, maxX: ${maxX}, maxY: ${maxY} },
	format: 'png',
	width: 1400,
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
`, 120);
		fs.writeFileSync(outFile, Buffer.from(r.b64, 'base64'));
		out({ ok: true, file: outFile, bytes: r.size, region: { minX, minY, maxX, maxY } });
	}
	console.log(USAGE);
	process.exit(1);
}

main().catch((e) => {
	console.error(String(e?.message ?? e));
	process.exit(2);
});
