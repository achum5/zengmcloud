// bits.mjs A.wasm B.wasm : the same plays through two builds of whole.c, bit for bit
/* global WebAssembly, console, performance, process */
import fs from "node:fs";
const J = JSON.parse(fs.readFileSync("/tmp/par.json")).slice(
	0,
	+(process.argv[4] ?? 6),
);
const blob = fs.readFileSync("/tmp/w.blob");
const run = (file) => {
	const e = new WebAssembly.Instance(
		new WebAssembly.Module(fs.readFileSync(file)),
	).exports;
	const at = e.room(blob.length);
	new Uint8Array(e.memory.buffer).set(blob, at);
	e.open(at, 70);
	const out = [];
	let ms = 0;
	for (const j of J) {
		const mk = e.mark();
		const f = (a) => {
			const p = e.room(a.length * 4);
			new Float32Array(e.memory.buffer).set(a, p / 4);
			return p;
		};
		const n = j.M * 20;
		const Q = e.room(40);
		new Int32Array(e.memory.buffer).set(j.Q, Q / 4);
		const ps = [f(j.x), f(j.ball), f(j.G), f(j.att), f(j.onat), f(j.hason), Q];
		const z = f(j.z),
			h = f(j.hn),
			ox = e.room(n * 4),
			oh = e.room(n * 4),
			job = e.room(72);
		new Int32Array(e.memory.buffer).set(
			[j.M, j.known, ...ps, j.to, j.td, z, h, ox, oh, 1, ...(j.in ?? [-1, -1])],
			job / 4,
		);
		const t = performance.now();
		e.play(job);
		ms += performance.now() - t;
		const I = new Int32Array(e.memory.buffer);
		out.push(...I.slice(ox / 4, ox / 4 + n), ...I.slice(oh / 4, oh / 4 + n));
		e.back(mk);
	}
	return [out, ms / J.length];
};
const [a, ta] = run(process.argv[2]),
	[b, tb] = run(process.argv[3]);
let d = 0;
for (let i = 0; i < a.length; i++) {
	if (a[i] !== b[i]) {
		d++;
	}
}
console.log(
	a.length,
	"numbers,",
	d,
	"not the same to the bit; ms a play",
	ta.toFixed(1),
	tb.toFixed(1),
);
