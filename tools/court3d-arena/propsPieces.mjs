// THE PROPS CUT INTO PIECES, EACH WITH COARSER ONES OF ITSELF (see
// src/ui/views/LiveGame/court3d/gpu/props.ts propsDrawn): run on each set
// after props.py or extras.py has exported it, over the file itself -
//
//   npm i meshoptimizer          (MIT; in a folder of its own, not the repo)
//   node tools/court3d-arena/propsPieces.mjs <that folder> public/img/arena/{props,sideline,courtside,extras}.bin
//
// (Run on a file already cut, it is cut again from its finest.) The points
// are left as they were exported - a coarser piece is fewer faces of the
// same points, their light and their pictures theirs - and only the faces
// are put in another order: the opaque ones a piece at a time, at each level
// in turn (every piece at the finest, then every piece at the next...), then
// the see-through. After the faces:
//   "PCES", pieces, levels, where the see-through faces start (u32 each)
//   how far off its finest each level may be (feet, f32 each: the finest 0)
//   each piece: its box (x0, y0, z0, x1, y1, z1 - feet, f32 each)
//   each level, each piece: how many of its indices (u32 each)
//
// A piece is whole things (what touches, kept together), so two pieces next
// to each other, one coarser than the other, have no crack between them.
import fs from "node:fs";
import path from "node:path";
import process from "node:process";
import { pathToFileURL } from "node:url";

const [lib, ...files] = process.argv.slice(2);
const { MeshoptEncoder, MeshoptSimplifier } = await import(
	pathToFileURL(path.join(lib, "node_modules/meshoptimizer/index.js")).href
);
await MeshoptEncoder.ready;
await MeshoptSimplifier.ready;

// How far off its finest each level is let be (feet).
const LEVELS = [0, 0.05, 0.1];
// A piece no longer than this, unless it is one thing (feet).
const PIECE = 12;
// Left as built at every level: the rims, drawn fatter far off by their own
// shape (see props.ts uRimPx).
const WHOLE = new Set([11]);
// How much its light and its material hold it: a tenth of the light's
// picture off, as a foot off.
const LIGHT = 10;
const MATERIAL = 100;
const SHAKE = 1;

for (const file of files) {
	const b = fs.readFileSync(file);
	const buf = b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength);
	const dv = new DataView(buf);
	const u32 = (at) => dv.getUint32(at, true);
	const points = u32(8);
	const clear = u32(16);
	const unit = dv.getFloat32(20, true);
	const bytes = u32(28);
	const pos = new Int16Array(buf, 36, points * 4);
	const lm = new Uint16Array(buf, 36 + points * 12, points * 2);
	const mat = new Uint8Array(buf, 36 + points * 16, points * 4);
	const from = 36 + points * 20;
	const Ix = bytes === 4 ? Uint32Array : Uint16Array;
	const n = u32(12) + clear;
	const all = Uint32Array.from(new Ix(buf, from, n));
	const after = from + ((n * bytes + 3) & ~3);
	// (Cut already: its finest are first, the see-through where it says.)
	const cutAlready = after < buf.byteLength && u32(after) === 0x53454350;
	let solid = u32(12);
	let clearAt = solid;
	if (cutAlready) {
		clearAt = u32(after + 12);
		const pieces = u32(after + 4);
		solid = 0;
		for (let i = 0; i < pieces; i++) {
			solid += u32(after + 16 + u32(after + 8) * 4 + pieces * 24 + i * 4);
		}
	}
	const seeThrough = all.slice(clearAt, clearAt + clear);

	// What touches: points in the same place, and those of a face.
	const place = new Map();
	const at = new Int32Array(points);
	for (let i = 0; i < points; i++) {
		const key = `${pos[i * 4]},${pos[i * 4 + 1]},${pos[i * 4 + 2]}`;
		if (!place.has(key)) {
			place.set(key, place.size);
		}
		at[i] = place.get(key);
	}
	const up = Int32Array.from({ length: place.size }, (_, i) => i);
	const root = (i) => {
		while (up[i] !== i) {
			up[i] = up[up[i]];
			i = up[i];
		}
		return i;
	};
	for (let k = 0; k < solid; k += 3) {
		const a = root(at[all[k]]);
		up[root(at[all[k + 1]])] = a;
		up[root(at[all[k + 2]])] = a;
	}
	const things = new Map();
	for (let k = 0; k < solid; k += 3) {
		const r = root(at[all[k]]);
		let t = things.get(r);
		if (!t) {
			t = { tris: [], lo: [1e9, 1e9, 1e9], hi: [-1e9, -1e9, -1e9] };
			things.set(r, t);
		}
		t.tris.push(k);
		for (let j = 0; j < 3; j++) {
			for (let c = 0; c < 3; c++) {
				const v = pos[all[k + j] * 4 + c] * unit;
				t.lo[c] = Math.min(t.lo[c], v);
				t.hi[c] = Math.max(t.hi[c], v);
			}
		}
	}

	// Cut in two across its longest, till short enough.
	const boxOf = (list) => ({
		lo: [0, 1, 2].map((c) => Math.min(...list.map((t) => t.lo[c]))),
		hi: [0, 1, 2].map((c) => Math.max(...list.map((t) => t.hi[c]))),
	});
	const pieces = [];
	const cut = (list) => {
		const { lo, hi } = boxOf(list);
		const long = hi[0] - lo[0] >= hi[1] - lo[1] ? 0 : 1;
		if (list.length > 1 && hi[long] - lo[long] > PIECE) {
			// (One thing most of the way across is a piece of its own.)
			const wide = list.filter(
				(t) => t.hi[long] - t.lo[long] > PIECE && list.length > 1,
			);
			if (wide.length > 0 && wide.length < list.length) {
				cut(wide);
				cut(list.filter((t) => !wide.includes(t)));
				return;
			}
			const mid = (lo[long] + hi[long]) / 2;
			const a = list.filter((t) => (t.lo[long] + t.hi[long]) / 2 < mid);
			if (a.length > 0 && a.length < list.length) {
				cut(a);
				cut(list.filter((t) => !a.includes(t)));
				return;
			}
		}
		pieces.push({
			lo,
			hi,
			tris: list.flatMap((t) => t.tris).sort((x, y) => x - y),
		});
	};
	cut([...things.values()]);

	const xyz = new Float32Array(points * 3);
	const more = new Float32Array(points * 6);
	for (let i = 0; i < points; i++) {
		for (let c = 0; c < 3; c++) {
			xyz[i * 3 + c] = pos[i * 4 + c] * unit;
		}
		more[i * 6] = lm[i * 2] / 65535;
		more[i * 6 + 1] = lm[i * 2 + 1] / 65535;
		more[i * 6 + 2] = mat[i * 4];
		more[i * 6 + 3] = mat[i * 4 + 1];
		more[i * 6 + 4] = mat[i * 4 + 2] / 255;
		more[i * 6 + 5] = mat[i * 4 + 3] / 255;
	}
	const index = [];
	const counts = LEVELS.map(() => []);
	for (const [l, off] of LEVELS.entries()) {
		for (const p of pieces) {
			const finest = p.tris.flatMap((k) => [all[k], all[k + 1], all[k + 2]]);
			let ix = finest;
			if (off > 0) {
				const whole = [];
				const rest = [];
				for (let k = 0; k < finest.length; k += 3) {
					(WHOLE.has(mat[finest[k] * 4]) ? whole : rest).push(
						...finest.slice(k, k + 3),
					);
				}
				const [less] = MeshoptSimplifier.simplifyWithAttributes(
					Uint32Array.from(rest),
					xyz,
					3,
					more,
					6,
					[LIGHT, LIGHT, MATERIAL, MATERIAL, SHAKE, SHAKE],
					null,
					0,
					off,
					["ErrorAbsolute", "Permissive", "Prune", "Sparse"],
				);
				ix = [...whole, ...less];
				if (ix.length > 0) {
					// (In an order the card goes through quickest; the points
					// stay where they are.)
					const order = Uint32Array.from(ix);
					const [renamed] = MeshoptEncoder.reorderMesh(order, true, false);
					const old = new Map();
					for (let i = 0; i < points; i++) {
						if (renamed[i] !== 0xffffffff) {
							old.set(renamed[i], i);
						}
					}
					ix = [...order].map((i) => old.get(i));
				}
			}
			for (const i of ix) {
				index.push(i);
			}
			counts[l].push(ix.length);
		}
	}
	const faces = counts.map((c) => c.reduce((s, v) => s + v, 0) / 3);
	process.stdout.write(
		`${path.basename(file)} ${pieces.length} pieces, faces ${faces.join(" ")}
`,
	);

	const opaque = index.length;
	index.push(...seeThrough);
	const long = (index.length * bytes + 3) & ~3;
	const tail =
		16 + LEVELS.length * 4 + pieces.length * (24 + LEVELS.length * 4);
	const out = new ArrayBuffer(from + long + tail);
	new Uint8Array(out).set(new Uint8Array(buf, 0, from));
	new Ix(out, from, index.length).set(index);
	const o = new DataView(out);
	o.setUint32(12, opaque, true);
	let w = from + long;
	const put = (v, float = false) => {
		if (float) {
			o.setFloat32(w, v, true);
		} else {
			o.setUint32(w, v, true);
		}
		w += 4;
	};
	put(0x53454350);
	put(pieces.length);
	put(LEVELS.length);
	put(opaque);
	for (const v of LEVELS) {
		put(v, true);
	}
	for (const p of pieces) {
		for (const v of [...p.lo, ...p.hi]) {
			put(v, true);
		}
	}
	for (const c of counts) {
		for (const v of c) {
			put(v);
		}
	}
	fs.writeFileSync(file, new Uint8Array(out));
}
