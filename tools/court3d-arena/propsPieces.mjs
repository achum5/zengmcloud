// THE PROPS CUT INTO PIECES, EACH WITH COARSER ONES OF ITSELF (see
// src/ui/views/LiveGame/court3d/gpu/props.ts propsDrawn): run on each set
// after props.py or extras.py has exported it, over the file itself -
//
//   npm i meshoptimizer          (MIT; in a folder of its own, not the repo)
//   node tools/court3d-arena/propsPieces.mjs <that folder> public/img/arena/{props,sideline,courtside,extras}.bin
//
// (Run on a file already cut, it is cut again from its finest.) No face of
// the finest is let be longer than FACE: one that runs on past a camera down among them,
// half of it behind it, has how far off it is worked out so roughly that it
// can come out in front of all there is. But for the points that takes, they
// are left as they were exported - a coarser piece is fewer faces of the
// same points, their light and their pictures theirs - and only the faces
// are put in another order: the opaque ones a piece at a time, at each level
// in turn (every piece at the finest, then every piece at the next...), then
// the see-through, then each of the things there are many of (see
// propfile.py) at each level in turn. Where those stand is put in order too,
// the ones near each other together. At the file's end:
//   "PCES", pieces, levels, where the see-through faces start (u32 each)
//   how far off its finest each level may be (feet, f32 each: the finest 0)
//   each piece: its box (x0, y0, z0, x1, y1, z1 - feet, f32 each)
//   each level, each piece: how many of its indices (u32 each)
//   each thing there are many of: how many of its indices at each level, how
//     many lots of it there are (u32 each); then each lot: how many stand in
//     it (u32: one after another), its box (f32 each)
//
// A thing none of which stands anywhere is the one before it again, made in
// fewer faces for farther off (see props.py many_of): that one's next level,
// as it was made - it stays in the file, for the next time it is cut.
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
// ... and no opaque face longer than this along any side of it (feet).
const FACE = 12;
// Left as built at every level: the rims, drawn fatter far off by their own
// shape (see props.ts uRimPx).
const WHOLE = new Set([11]);
// How much its light and its material hold it: a tenth of the light's
// picture off, as a foot off.
const LIGHT = 10;
const MATERIAL = 100;
const SHAKE = 1;
// Where one of a thing there are many of stands, so many bytes.
const COPY = 12;

// The opaque faces with none of their sides longer than FACE: each side that
// is, halved till it isn't (the same way in both faces it is a side of, so
// no crack between them). `add`: a new point halfway between two.
const shortened = (faces, xyzOf, add) => {
	const out = [];
	const halves = new Map();
	const half = (a, b) => {
		const key = a < b ? `${a},${b}` : `${b},${a}`;
		if (!halves.has(key)) {
			halves.set(key, add(Math.min(a, b), Math.max(a, b)));
		}
		return halves.get(key);
	};
	const long = (a, b) => {
		const p = xyzOf(a);
		const q = xyzOf(b);
		return Math.hypot(p[0] - q[0], p[1] - q[1], p[2] - q[2]);
	};
	const face = (a, b, c) => {
		const sides = [long(a, b), long(b, c), long(c, a)];
		const most = Math.max(...sides);
		if (most <= FACE) {
			out.push(a, b, c);
			return;
		}
		// (Turned so that its longest is a to b.)
		const k = sides.indexOf(most);
		const [p, q, r] = [
			[a, b, c],
			[b, c, a],
			[c, a, b],
		][k];
		const m = half(p, q);
		face(p, m, r);
		face(m, q, r);
	};
	for (let k = 0; k < faces.length; k += 3) {
		face(faces[k], faces[k + 1], faces[k + 2]);
	}
	return out;
};

for (const file of files) {
	const b = fs.readFileSync(file);
	const buf = b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength);
	const dv = new DataView(buf);
	const u32 = (at) => dv.getUint32(at, true);
	if (u32(4) !== 2) {
		throw new Error(`${file}: another version`);
	}
	const had = u32(8);
	const clear = u32(16);
	const unit = dv.getFloat32(20, true);
	const bytes = u32(28);
	const kinds = u32(40);
	const every = u32(44);
	let pos = new Int16Array(buf, 48, had * 4);
	let uv = new Uint16Array(buf, 48 + had * 8, had * 2);
	let lm = new Uint16Array(buf, 48 + had * 12, had * 2);
	let mat = new Uint8Array(buf, 48 + had * 16, had * 4);
	const faces0 = 48 + had * 20;
	const Ix = bytes === 4 ? Uint32Array : Uint16Array;
	const all = Uint32Array.from(new Ix(buf, faces0, every));
	const table = faces0 + ((every * bytes + 3) & ~3);
	const things = Array.from({ length: kinds }, (_, k) => ({
		first: u32(table + k * 12),
		n: u32(table + k * 12 + 4),
		many: u32(table + k * 12 + 8),
	}));
	let after = table + kinds * 12;
	for (const t of things) {
		t.at = after;
		after += t.many * COPY;
	}
	// (Cut already: its finest are first, the see-through where it says.)
	let solid = u32(12);
	let clearAt = solid;
	if (after < buf.byteLength && u32(after) === 0x53454350) {
		clearAt = u32(after + 12);
		const pieces = u32(after + 4);
		solid = 0;
		for (let i = 0; i < pieces; i++) {
			solid += u32(after + 16 + u32(after + 8) * 4 + pieces * 24 + i * 4);
		}
	}
	const seeThrough = all.slice(clearAt, clearAt + clear);
	const finests = things.map((t) => all.slice(t.first, t.first + t.n));

	// What touches: points in the same place, and those of a face.
	const place = new Map();
	const at = new Int32Array(had);
	for (let i = 0; i < had; i++) {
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
	const whole = new Map();
	for (let k = 0; k < solid; k += 3) {
		const r = root(at[all[k]]);
		let t = whole.get(r);
		if (!t) {
			t = { tris: [], lo: [1e9, 1e9, 1e9], hi: [-1e9, -1e9, -1e9] };
			whole.set(r, t);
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
	const cut = (list, out) => {
		const { lo, hi } = boxOf(list);
		const long = hi[0] - lo[0] >= hi[1] - lo[1] ? 0 : 1;
		if (list.length > 1 && hi[long] - lo[long] > PIECE) {
			// (One thing most of the way across is a piece of its own.)
			const wide = list.filter(
				(t) => t.hi[long] - t.lo[long] > PIECE && list.length > 1,
			);
			if (wide.length > 0 && wide.length < list.length) {
				cut(wide, out);
				cut(
					list.filter((t) => !wide.includes(t)),
					out,
				);
				return;
			}
			const mid = (lo[long] + hi[long]) / 2;
			const a = list.filter((t) => (t.lo[long] + t.hi[long]) / 2 < mid);
			if (a.length > 0 && a.length < list.length) {
				cut(a, out);
				cut(
					list.filter((t) => !a.includes(t)),
					out,
				);
				return;
			}
		}
		out.push({ lo, hi, list });
	};
	cut([...whole.values()], pieces);

	for (const p of pieces) {
		p.tris = p.list.flatMap((t) => t.tris).sort((x, y) => x - y);
	}

	// None of them too long.
	const added = { pos: [], uv: [], lm: [], mat: [] };
	let points = had;
	const partOf = (was, more, wide, i) =>
		i < had
			? was.subarray(i * wide, (i + 1) * wide)
			: more.slice((i - had) * wide, (i - had + 1) * wide);
	const short = (faces) =>
		shortened(
			faces,
			(i) => [...partOf(pos, added.pos, 4, i)].map((v) => v * unit),
			(i, j) => {
				for (const [was, more, wide] of [
					[pos, added.pos, 4],
					[uv, added.uv, 2],
					[lm, added.lm, 2],
				]) {
					const a = partOf(was, more, wide, i);
					const b = partOf(was, more, wide, j);
					for (let k = 0; k < wide; k++) {
						more.push(Math.round((a[k] + b[k]) / 2));
					}
				}
				added.mat.push(...partOf(mat, added.mat, 4, i));
				points += 1;
				return points - 1;
			},
		);
	// (Only as it is seen from near by: the coarser ones of it, from up where
	// all of it is in front of the camera, as few as they were.)
	const shorts = pieces.map((p) =>
		short(p.tris.flatMap((k) => [all[k], all[k + 1], all[k + 2]])),
	);
	if (points > had) {
		if (bytes === 2 && points > 65536) {
			throw new Error(`${file}: too many points`);
		}
		pos = Int16Array.from([...pos, ...added.pos]);
		uv = Uint16Array.from([...uv, ...added.uv]);
		lm = Uint16Array.from([...lm, ...added.lm]);
		mat = Uint8Array.from([...mat, ...added.mat]);
	}
	const from = 48 + points * 20;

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
	// Its faces, no more than so far off.
	const coarser = (finest, off) => {
		if (off === 0) {
			return finest;
		}
		const asBuilt = [];
		const rest = [];
		for (let k = 0; k < finest.length; k += 3) {
			(WHOLE.has(mat[finest[k] * 4]) ? asBuilt : rest).push(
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
		const ix = [...asBuilt, ...less];
		if (ix.length === 0) {
			return ix;
		}
		// (In an order the card goes through quickest; the points stay where
		// they are.)
		const order = Uint32Array.from(ix);
		const [renamed] = MeshoptEncoder.reorderMesh(order, true, false);
		const old = new Map();
		for (let i = 0; i < points; i++) {
			if (renamed[i] !== 0xffffffff) {
				old.set(renamed[i], i);
			}
		}
		return [...order].map((i) => old.get(i));
	};
	const index = [];
	const counts = LEVELS.map(() => []);
	for (const [l, off] of LEVELS.entries()) {
		for (const [i, p] of pieces.entries()) {
			const ix =
				l === 0
					? shorts[i]
					: coarser(
							p.tris.flatMap((k) => [all[k], all[k + 1], all[k + 2]]),
							off,
						);
			for (const i of ix) {
				index.push(i);
			}
			counts[l].push(ix.length);
		}
	}
	const opaque = index.length;
	index.push(...seeThrough);

	// THE THINGS THERE ARE MANY OF: each at each level, and where they stand
	// in lots of what is near each other.
	for (const [k, t] of things.entries()) {
		const finest = finests[k];
		const made = [finest];
		while (t.many > 0 && things[k + made.length]?.many === 0) {
			made.push(finests[k + made.length]);
		}
		t.first = index.length;
		t.levels = LEVELS.map((off, l) => {
			// (Past the last it was made in, fewer of that one's.)
			const ix =
				l < made.length ? made[l] : coarser(made.at(-1), t.many > 0 ? off : 0);
			for (const i of ix) {
				index.push(i);
			}
			return ix.length;
		});
		const used = [...new Set(finest)];
		const each = Array.from({ length: t.many }, (_, c) => {
			const o = t.at + c * COPY;
			const [x, y, z] = [0, 2, 4].map((k) => dv.getInt16(o + k, true) * unit);
			const fx = dv.getInt8(o + 6) / 127;
			const fy = dv.getInt8(o + 7) / 127;
			const lo = [1e9, 1e9, 1e9];
			const hi = [-1e9, -1e9, -1e9];
			for (const i of used) {
				const [px, py, pz] = [0, 1, 2].map((k) => xyz[i * 3 + k]);
				const at = [x + px * fy + py * fx, y + py * fy - px * fx, z + pz];
				for (let k = 0; k < 3; k++) {
					lo[k] = Math.min(lo[k], at[k]);
					hi[k] = Math.max(hi[k], at[k]);
				}
			}
			return { lo, hi, o };
		});
		t.lots = [];
		if (each.length > 0) {
			cut(each, t.lots);
		}
	}
	const faces = counts.map((c) => c.reduce((s, v) => s + v, 0) / 3);
	process.stdout.write(
		`${path.basename(file)} ${pieces.length} pieces, faces ${faces.join(" ")}; ${things
			.map(
				(t) =>
					`${t.levels.map((n) => n / 3).join("/")} x${t.many} in ${t.lots.length}`,
			)
			.join(", ")}
`,
	);

	const long = (index.length * bytes + 3) & ~3;
	const standing = things.reduce((sum, t) => sum + t.many, 0);
	const tail =
		16 +
		LEVELS.length * 4 +
		pieces.length * (24 + LEVELS.length * 4) +
		things.reduce(
			(sum, t) => sum + LEVELS.length * 4 + 4 + t.lots.length * 28,
			0,
		);
	const out = new ArrayBuffer(
		from + long + kinds * 12 + standing * COPY + tail,
	);
	new Uint8Array(out).set(new Uint8Array(buf, 0, 48));
	new Int16Array(out, 48, points * 4).set(pos);
	new Uint16Array(out, 48 + points * 8, points * 2).set(uv);
	new Uint16Array(out, 48 + points * 12, points * 2).set(lm);
	new Uint8Array(out, 48 + points * 16, points * 4).set(mat);
	new Ix(out, from, index.length).set(index);
	const o = new DataView(out);
	o.setUint32(8, points, true);
	o.setUint32(12, opaque, true);
	o.setUint32(44, index.length, true);
	let w = from + long;
	const put = (v, float = false) => {
		if (float) {
			o.setFloat32(w, v, true);
		} else {
			o.setUint32(w, v, true);
		}
		w += 4;
	};
	for (const t of things) {
		put(t.first);
		put(t.levels[0]);
		put(t.many);
	}
	for (const t of things) {
		for (const c of t.lots.flatMap((lot) => lot.list)) {
			new Uint8Array(out, w, COPY).set(new Uint8Array(buf, c.o, COPY));
			w += COPY;
		}
	}
	put(0x53454350);
	put(pieces.length);
	put(LEVELS.length);
	put(opaque);
	for (const v of LEVELS) {
		put(v, true);
	}
	const putBox = ({ lo, hi }) => {
		for (const v of [...lo, ...hi]) {
			put(v, true);
		}
	};
	pieces.forEach(putBox);
	for (const v of counts.flat()) {
		put(v);
	}
	for (const t of things) {
		t.levels.forEach((n) => put(n));
		put(t.lots.length);
		for (const lot of t.lots) {
			put(lot.list.length);
			putBox(lot);
		}
	}
	fs.writeFileSync(file, new Uint8Array(out));
}
