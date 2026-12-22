// What this machine's WebKit does: its clean-up log, and the growable room.
import { spawnSync } from "node:child_process";
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import http from "node:http";
process.env.DEBUG = "pw:browser";
const { webkit } = await import("playwright");
const srv = http.createServer((q, r) => {
	r.setHeader("content-type", "text/html");
	r.end("<body>x");
});
await new Promise((r) => srv.listen(3999, r));
const web = () => {
	let best = 0;
	let text = "";
	for (const p of readdirSync("/proc").filter((x) => /^\d+$/.test(x))) {
		try {
			if (!/WPEWebProcess|WebKitWebProcess/.test(readFileSync(`/proc/${p}/cmdline`, "utf8"))) continue;
			const r = readFileSync(`/proc/${p}/smaps_rollup`, "utf8");
			const mb = Number(/Private_Dirty:\s+(\d+)/.exec(r)[1]) / 1024;
			if (mb > best) {
				best = mb;
				text = p;
			}
		} catch {}
	}
	return [text, Math.round(best)];
};
for (const room of [false, true]) {
	const b = await webkit.launch({ env: { ...process.env, JSC_logGC: "1" } });
	const page = await b.newPage();
	await page.goto("http://localhost:3999/");
	console.log("room", room, "resize" in ArrayBuffer.prototype, await page.evaluate(() => ["resize" in ArrayBuffer.prototype, navigator.userAgent]));
	const out = [];
	for (let i = 0; i < 16; i++) {
		const ms = await page.evaluate((room) => {
			globalThis.keep ??= [];
			if (room && !globalThis.held) globalThis.held = [new ArrayBuffer(0, { maxByteLength: 134217728 }), new ArrayBuffer(134217728, { maxByteLength: 134217728 })];
			const t = performance.now();
			let live = [];
			for (let k = 0; k < 60; k++) {
				const a = [];
				for (let j = 0; j < 20000; j++) a.push({ j, k, s: [j, k, j * 0.5] });
				live.push(a);
				if (live.length > 12) live.shift();
			}
			globalThis.keep = live;
			if (room) globalThis.now = new ArrayBuffer(50331648, { maxByteLength: 50331648 });
			return Math.round(performance.now() - t);
		}, room);
		await new Promise((r) => setTimeout(r, 400));
		out.push(`${web()[1]}(${ms}ms)`);
	}
	console.log("tab MB", out.join(" "));
	await b.close();
}
srv.close();
process.exit(0);
