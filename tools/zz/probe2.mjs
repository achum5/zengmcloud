import { readFileSync, readdirSync } from "node:fs";
import http from "node:http";
process.env.DEBUG = "pw:browser";
const lines = [];
const w = process.stderr.write.bind(process.stderr);
process.stderr.write = (c, ...m) => { const s = String(c); if (s.includes("pw:browser")) { lines.push(...s.split("\n")); return true; } return w(c, ...m); };
const { webkit } = await import("playwright");
const srv = http.createServer((q, r) => { r.setHeader("content-type", "text/html"); r.end("<body>x"); });
await new Promise((r) => srv.listen(3998, r));
const web = () => { let best = 0; for (const p of readdirSync("/proc").filter((x) => /^\d+$/.test(x))) { try { if (!/WPEWebProcess/.test(readFileSync(`/proc/${p}/cmdline`, "utf8"))) continue; best = Math.max(best, Number(/Private_Dirty:\s+(\d+)/.exec(readFileSync(`/proc/${p}/smaps_rollup`, "utf8"))[1]) / 1024); } catch {} } return Math.round(best); };
const work = (how) => {
	const room = (mb) => new ArrayBuffer(mb * 2 ** 20, { maxByteLength: mb * 2 ** 20 + 65536 });
	const old = () => { const a = room(128), b = room(128); if (a.byteLength === b.byteLength) { room(48); room(48); } };
	const small = (n) => { for (let i = 0; i < n; i++) room(4); };
	const holding = () => { const h = room(128); small(50); return h.byteLength; };
	const now = () => { if (holding() > 0) small(50); };
	const keep = []; for (let i = 0; i < 400000; i++) keep.push({ i, a: [i, i * 0.5], s: { x: i } });
	let mid = []; let last = performance.now(); let gc = 0, beats = 0, rounds = 0;
	const t0 = last;
	while (performance.now() - t0 < 12000) {
		const a = []; for (let j = 0; j < 4000; j++) a.push({ j, k: [j, rounds, j * 0.5], v: { q: j } });
		mid.push(a); if (mid.length > 60) mid = mid.slice(40); rounds++;
		const t = performance.now();
		if (t - last > 1000) { last = t; if (how !== "none") { const c = performance.now(); (how === "old" ? old : now)(); gc += performance.now() - c; beats++; } }
	}
	postMessage({ how, rounds, beats, ms: Math.round(gc / Math.max(1, beats)), keep: keep.length + mid.length });
};
for (const how of (process.argv[2] ?? "none,old,new").split(",")) {
	lines.length = 0;
	const b = await webkit.launch({ env: { ...process.env, JSC_logGC: "1" } });
	const page = await b.newPage(); await page.goto("http://localhost:3998/");
	const p = page.evaluate(([src, how]) => new Promise((r) => { const wk = new Worker(URL.createObjectURL(new Blob([`(${src})(${JSON.stringify(how)})`]))); wk.onmessage = (e) => r(e.data); }), [String(work), how]);
	const s = []; let on = true; (async () => { while (on) { s.push(web()); await new Promise((r) => setTimeout(r, 100)); } })();
	const out = await p; on = false;
	const S = s.slice(20); const full = lines.filter((l) => /=> Full/.test(l)).length, eden = lines.filter((l) => /=> Eden/.test(l)).length;
	console.log(JSON.stringify(out), "tab most", Math.max(...S), "mean", Math.round(S.reduce((a, b) => a + b, 0) / S.length), "full", full, "eden", eden);
	await b.close();
}
process.exit(0);
