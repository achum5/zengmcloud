// A REAL MAN'S FACE under each player's own drawing (see headGeo.ts field):
// a sculpted head (Blender Studio's Human Base Meshes, CC0) read off as how
// far out of him he is at each point of the front of him - his brow, his
// sockets and lids, his cheekbones, his lips, his chin, the edge of his jaw
// (tools/heads/man.py makes the file; his nose and his ears are objects of
// their own). Each player's is that face laid under his own: his eyes, the
// foot of his nose, his mouth and his chin where his are drawn, as wide at
// each height as he is drawn - so he is himself, on bones.

export type ManMarks = {
	brow: number;
	eye: number;
	noseRoot: number;
	nose: number;
	mouth: number;
	chin: number;
	eyeX: number;
	eyeIn: [number, number];
	eyeOut: [number, number];
	mouthX: number;
};
// (A row each mm down from his crown, `n` columns across half of him from
// his middle to his edge, closer together toward it; mm, from his ear
// canal: `z` how far out he is, `shade` what the rest of him keeps the
// light off - 0 to 1 - `lip` his lips; and for each row his edge: how far
// across, how far out there.)
export type Man = {
	n: number;
	rows: number;
	z: Float32Array;
	shade: Float32Array;
	lip: Float32Array;
	edge: Float32Array;
	side: Float32Array;
	marks: ManMarks;
};

export const MAN_FILE = { v: 4 };
export const manUrl = () => `/img/heads/man.bin?v=${MAN_FILE.v}`;

export const parseMan = (buf: ArrayBuffer): Man => {
	const tag = new Uint8Array(buf, 0, 4);
	if (String.fromCharCode(...tag) !== "HMN1") {
		throw new Error("not a sculpted face");
	}
	const long = new DataView(buf).getUint32(4, true);
	const meta = JSON.parse(
		new TextDecoder().decode(new Uint8Array(buf, 8, long)),
	) as {
		q: number;
		n: number;
		rows: number;
		at: { rows: number; z: number; shade: number; lip: number };
		marks: ManMarks;
	};
	const { q, n, rows, at, marks } = meta;
	const from = 8 + long;
	const all = n * rows;
	const mm = new Int16Array(buf, from + at.rows, rows * 2);
	const part = (o: number) =>
		Float32Array.from(new Uint8Array(buf, from + o, all), (v) => v / 255);
	return {
		n,
		rows,
		z: Float32Array.from(new Int16Array(buf, from + at.z, all), (v) => v / q),
		shade: part(at.shade),
		lip: part(at.lip),
		edge: Float32Array.from({ length: rows }, (_, y) => mm[y * 2]! / q),
		side: Float32Array.from({ length: rows }, (_, y) => mm[y * 2 + 1]! / q),
		marks,
	};
};

let loading: Promise<Man | undefined> | undefined;
export const loadMan = (): Promise<Man | undefined> => {
	if (!loading) {
		const mine = (async () => {
			try {
				const r = await fetch(manUrl());
				return r.ok ? parseMan(await r.arrayBuffer()) : undefined;
			} catch {
				return undefined;
			}
		})();
		loading = mine;
		// (Not had: asked for again, next time.)
		void mine.then((man) => {
			if (!man && loading === mine) {
				loading = undefined;
			}
		});
	}
	return loading;
};

// (faces.js units to a mm of him.)
export const MAN_MM = 400 / 230;

// WHERE A PLAYER'S OWN FACE IS (faces.js units: across from the middle of
// him, down his drawing): his crown and his chin; the foot of his nose; the
// line between his lips (its middle, half as wide, its tilt and its sag -
// see faceRig.ts); each of his eyes' corners, and how far over and under
// the line between them his lids go.
export type ManOn = {
	crown: number;
	chin: number;
	nose: number;
	mouth: { y: number; half: number; tilt: number; bow: number; x: number };
	eyes: {
		inner: readonly [number, number];
		outer: readonly [number, number];
		up: number;
		low: number;
	}[];
	// (His own bones, 0 to 1 and -1 to 1 about the sculpt's: see BONES.)
	bones?: ManBones;
	// (How far across he goes at a height of him: half as wide.)
	half: (y: number) => number;
};
// HIS OWN BONES, on the one man's: how full his cheeks are (0 - 1: as fat as
// he is), how heavy his brow, how high and far out his cheekbones, how far
// out his chin, how square the corner of his jaw, how full his lips (-1 to
// 1). Each a swell on him so far out (mm), so far across a row (of it) and
// down him (mm), so far round.
export type ManBones = {
	cheeks: number;
	brow: number;
	cheekbones: number;
	chin: number;
	jaw: number;
	lips: number;
};
const BONES = [
	["cheeks", 6.5, 0.7, 172, 0.24, 27],
	["cheeks", 3, 0.45, 200, 0.3, 16],
	["brow", 2.2, 0.38, 93, 0.36, 9],
	["cheekbones", 2.4, 0.66, 131, 0.2, 15],
	["chin", 3.6, 0, 214, 0.55, 15],
	["jaw", 2.6, 0.85, 192, 0.16, 18],
	["lips", 1.5, 0, 183, 0.42, 9],
] as const;
export type ManAt = { z: number; shade: number; lip: number };

const smooth = (t: number) => {
	const u = t < 0 ? 0 : t > 1 ? 1 : t;
	return u * u * (3 - 2 * u);
};
// (Through points, never turning back between them: Fritsch and Carlson's.)
const through = (xs: readonly number[], ys: readonly number[]) => {
	const n = xs.length;
	const d: number[] = [];
	for (let i = 0; i + 1 < n; i++) {
		d.push((ys[i + 1]! - ys[i]!) / (xs[i + 1]! - xs[i]!));
	}
	const m = xs.map((_, i) => {
		const a = d[i - 1];
		const b = d[i];
		if (a === undefined || b === undefined) {
			return a ?? b!;
		}
		return a * b <= 0 ? 0 : (2 * a * b) / (a + b);
	});
	return (x: number) => {
		let i = 0;
		while (i + 2 < n && x > xs[i + 1]!) {
			i++;
		}
		const h = xs[i + 1]! - xs[i]!;
		const t = (x - xs[i]!) / h;
		if (t <= 0) {
			return ys[i]! + (x - xs[i]!) * m[i]!;
		}
		if (t >= 1) {
			return ys[i + 1]! + (x - xs[i + 1]!) * m[i + 1]!;
		}
		const t2 = t * t;
		const t3 = t2 * t;
		return (
			(2 * t3 - 3 * t2 + 1) * ys[i]! +
			(t3 - 2 * t2 + t) * h * m[i]! +
			(3 * t2 - 2 * t3) * ys[i + 1]! +
			(t3 - t2) * h * m[i + 1]!
		);
	};
};

// (His lids on the sculpt, over and under the line between his eye's
// corners, mm; how far round an eye, a mouth, the sculpt is moved onto his:
// mm, faces.js units.)
const LIDS = { up: 6.6, low: 3.4 };
const EYE_ROUND = { x: 17, y: 13 };
const MOUTH_ROUND = 30;
// (Across a row, so much further out in the middle of it than it would be:
// no more than turns it back.)
const PULL = [-0.5, 0.42] as const;

// THE SCULPT ON HIM: what it is at (x, y) of his drawing - across from the
// middle of him, down it - in faces.js units out from his ear canal; and
// for a height of him, how far out his edge is.
// (The sculpt's lips are full, their color gone before their corners: his as
// wide as his mouth is drawn, so much thinner, within so many mm of the line
// between them.)
const LIPS = { wide: 1.14, thin: 0.22, over: 11 };
export const manOn = (man: Man, on: ManOn) => {
	const M = man.marks;
	const eyeY =
		on.eyes.length > 0
			? on.eyes.reduce((s, e) => s + (e.inner[1] + e.outer[1]) / 2, 0) /
				on.eyes.length
			: on.crown + ((on.chin - on.crown) * M.eye) / M.chin;
	const eyeX =
		on.eyes.length > 0
			? on.eyes.reduce(
					(s, e) => s + Math.abs((e.inner[0] + e.outer[0]) / 2),
					0,
				) / on.eyes.length
			: undefined;
	const eyeMid = (M.eyeIn[1] + M.eyeOut[1]) / 2;
	const down = through(
		[on.crown, eyeY, on.nose, on.mouth.y, on.chin],
		[0, eyeMid, M.nose, M.mouth, M.chin],
	);
	const rowAt = (f: Float32Array, mm: number) => {
		const y = Math.min(man.rows - 1, Math.max(0, mm));
		const a = Math.floor(y);
		const b = Math.min(man.rows - 1, a + 1);
		return f[a]! + (f[b]! - f[a]!) * (y - a);
	};
	// (How far across a row each of his is on the sculpt's, and his: the
	// pull between them there - see PULL - carried up and down.)
	const pull = (his: number, theirs: number) =>
		his <= 0.05 || his >= 0.95
			? 0
			: Math.min(
					PULL[1],
					Math.max(PULL[0], (theirs / his - 1) / (1 - his * his)),
				);
	const eyePull =
		eyeX === undefined
			? 0
			: pull(eyeX / on.half(eyeY), M.eyeX / rowAt(man.edge, eyeMid));
	const mouthPull = pull(
		(on.mouth.half * LIPS.wide) / on.half(on.mouth.y),
		M.mouthX / rowAt(man.edge, M.mouth),
	);
	const pulls = through(
		[0, 60, eyeMid, 140, M.mouth, M.chin],
		[0, eyePull * 0.5, eyePull, (eyePull + mouthPull) / 2, mouthPull, 0],
	);
	const across = (u: number, mm: number) => {
		const v = Math.min(1, u);
		return v * (1 + pulls(mm) * (1 - v * v));
	};
	const slit = (x: number) => {
		const m = on.mouth;
		const u = Math.min(1, Math.max(-1, (x - m.x) / Math.max(1, m.half)));
		return (
			m.tilt * Math.min(m.half, Math.max(-m.half, x - m.x)) +
			m.bow * (1 - u * u)
		);
	};
	// (Each eye: where its corners and lids come on the sculpt, and so how
	// far the sculpt's are from them.)
	const eyes = on.eyes.map((e) => {
		const at = (p: readonly [number, number]) => {
			const mm = down(p[1]);
			return [
				across(Math.abs(p[0]) / on.half(p[1]), mm) * rowAt(man.edge, mm),
				mm,
			] as const;
		};
		const a = at(e.inner);
		const b = at(e.outer);
		const long = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1;
		const per = (down(eyeY + 1) - down(eyeY - 1)) / 2;
		return {
			s: Math.sign(e.inner[0] + e.outer[0]) || 1,
			a,
			long,
			ex: (b[0] - a[0]) / long,
			ey: (b[1] - a[1]) / long,
			da: [M.eyeIn[0] - a[0], M.eyeIn[1] - a[1]] as const,
			db: [M.eyeOut[0] - b[0], M.eyeOut[1] - b[1]] as const,
			up: Math.max(1, e.up * per),
			low: Math.max(0.5, e.low * per),
		};
	});
	const lids = (e: (typeof eyes)[number], xm: number, ym: number) => {
		const dx = xm - e.a[0];
		const dy = ym - e.a[1];
		const t = (dx * e.ex + dy * e.ey) / e.long;
		const v = -(dy * e.ex - dx * e.ey);
		const tt = Math.min(1, Math.max(0, t));
		const off = t < 0 ? -t * e.long : t > 1 ? (t - 1) * e.long : 0;
		const far = (off / EYE_ROUND.x) ** 2 + (v / EYE_ROUND.y) ** 2;
		const w = Math.exp(-far * 1.2);
		if (w < 0.004) {
			return;
		}
		// (Its lids open as far as his: as high along it as they go.)
		const arch = Math.sin(Math.PI * tt) ** 0.7;
		const upBy = (LIDS.up - e.up) * arch;
		const lowBy = (LIDS.low - e.low) * arch;
		const lift =
			v >= 0
				? upBy * Math.min(1, v / Math.max(0.5, e.up * arch))
				: -lowBy * Math.min(1, -v / Math.max(0.5, e.low * arch));
		return [
			w * (e.da[0] + (e.db[0] - e.da[0]) * tt),
			w * (e.da[1] + (e.db[1] - e.da[1]) * tt - lift),
		] as const;
	};
	const { n, rows } = man;
	const bones = BONES.map(([key, out, u, y, ru, ry]) => ({
		out: (on.bones?.[key] ?? 0) * out,
		u,
		y,
		ru,
		ry,
	})).filter((b) => b.out !== 0);
	const at = (x: number, y: number): ManAt => {
		const near = Math.exp(-(((y - on.mouth.y) / MOUTH_ROUND) ** 2));
		const yy = near > 0.01 ? y - near * slit(x) : y;
		let ym = down(yy);
		let xm = across(Math.abs(x) / on.half(y), ym) * rowAt(man.edge, ym);
		const off = ym - M.mouth;
		ym += off * LIPS.thin * Math.exp(-((off / LIPS.over) ** 2));
		for (const e of eyes) {
			if (e.s * x > 0) {
				const by = lids(e, xm, ym);
				if (by) {
					xm += by[0];
					ym += by[1];
				}
			}
		}
		ym = Math.min(rows - 1, Math.max(0, ym));
		const s = Math.min(1, Math.max(0, xm) / rowAt(man.edge, ym));
		const f = (Math.asin(s) / (Math.PI / 2)) * (n - 1);
		const c0 = Math.min(n - 2, Math.floor(f));
		const r0 = Math.min(rows - 2, Math.floor(ym));
		const tx = f - c0;
		const ty = ym - r0;
		const i = r0 * n + c0;
		const of = (g: Float32Array) =>
			(g[i]! * (1 - tx) + g[i + 1]! * tx) * (1 - ty) +
			(g[i + n]! * (1 - tx) + g[i + n + 1]! * tx) * ty;
		let own = 0;
		for (const b of bones) {
			const q = ((s - b.u) / b.ru) ** 2 + ((ym - b.y) / b.ry) ** 2;
			if (q < 5) {
				own += b.out * Math.exp(-q);
			}
		}
		// (None of it at his edge.)
		own *= smooth((1 - s) / 0.12);
		return {
			z: (of(man.z) + own) * MAN_MM,
			shade: of(man.shade),
			lip: of(man.lip),
		};
	};
	// (Where a height of the sculpt's is on him.)
	const upTo = (mm: number) => {
		let a = on.crown;
		let b = on.chin;
		for (let i = 0; i < 24; i++) {
			const m = (a + b) / 2;
			if (down(m) < mm) {
				a = m;
			} else {
				b = m;
			}
		}
		return (a + b) / 2;
	};
	return {
		at,
		// (Where his nose begins, between his brows.)
		noseRoot: upTo(M.noseRoot),
		side: (y: number) => rowAt(man.side, down(y)) * MAN_MM,
		// (How far down the sculpt a height of him is, mm.)
		down,
	};
};
export type ManFace = ReturnType<typeof manOn>;
