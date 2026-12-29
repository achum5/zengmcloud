// HIS JOINTS, as the network knows them (see mover.ts): 21 points in feet, on
// one body - a typical man's, legs of LEG - the floor's middle at nought, y the
// other way from the court's. Left then right: shoulders, elbows, wrists, hips,
// knees, ankles, toes, heels; between his shoulders, his face, his fingers
// (left, right), the top of his head.
export const POINTS = 21;
export const N3 = POINTS * 3;
export const LEG = 3.05;

// Each bone from the hips out: which point, off which (-1: the middle of his
// hips), how long.
const BONES = [
	[6, -1, 0.2853],
	[7, -1, 0.2853],
	[8, 6, 1.5709],
	[9, 7, 1.5709],
	[10, 8, 1.4794],
	[11, 9, 1.4794],
	[12, 10, 0.6328],
	[13, 11, 0.6328],
	[14, 10, 0.218],
	[15, 11, 0.218],
	[16, -1, 1.9768],
	[0, 16, 0.6426],
	[1, 16, 0.6426],
	[2, 0, 1.0056],
	[3, 1, 1.0056],
	[4, 2, 0.9272],
	[5, 3, 0.9272],
	[18, 4, 0.288],
	[19, 5, 0.288],
	[17, 16, 0.5086],
	[20, 17, 0.481],
] as const;
const THIGH = 1.5709;
const SHIN = 1.4794;

// Which way he faces: square to his hips, and a bit to his shoulders.
export const facingOf = (X: Float64Array, at: number): number => {
	const way = (a: number, b: number) => {
		const x = X[at + a * 3]! - X[at + b * 3]!;
		const y = X[at + a * 3 + 1]! - X[at + b * 3 + 1]!;
		const z = X[at + a * 3 + 2]! - X[at + b * 3 + 2]!;
		const n = Math.max(1e-6, Math.sqrt(x * x + y * y));
		return [x / n, y / n, z] as const;
	};
	const h = way(6, 7);
	const s = way(0, 1);
	return Math.atan2(-(h[0] + 0.6 * s[0]), h[1] + 0.6 * s[1]);
};

// Every bone as long as it is, the way it goes - the frame at `at`.
const OLD = new Float64Array(N3);
export const toLength = (X: Float64Array, at: number): void => {
	for (let i = 0; i < N3; i++) {
		OLD[i] = X[at + i]!;
	}
	const mid = [0, 1, 2].map((c) => (OLD[18 + c]! + OLD[21 + c]!) / 2);
	for (const [a, b, l] of BONES) {
		const from = (c: number) => (b < 0 ? mid[c]! : OLD[b * 3 + c]!);
		const x = OLD[a * 3]! - from(0);
		const y = OLD[a * 3 + 1]! - from(1);
		const z = OLD[a * 3 + 2]! - from(2);
		const k = l / Math.max(1e-6, Math.sqrt(x * x + y * y + z * z));
		const o = at + a * 3;
		const p = at + b * 3;
		X[o] = (b < 0 ? mid[0]! : X[p]!) + x * k;
		X[o + 1] = (b < 0 ? mid[1]! : X[p + 1]!) + y * k;
		X[o + 2] = (b < 0 ? mid[2]! : X[p + 2]!) + z * k;
	}
};

// THE FOOT HE TURNS ON: stood with the ball in both hands he may step with the one
// foot, not with both. From the first frame he is so (`on`), the foot that is down -
// of two, the one that would go the least - stays there till he no longer is; then
// over so many frames goes back to its own way. `was`: which one it was as the frames
// before `past` ended, or -1. Which it is as the last of them ends.
const FREED = 4;
export const pivotHeld = (
	X: Float64Array,
	down: Uint8Array,
	n: number,
	past: number,
	last: number,
	on: (t: number) => boolean,
	was: number,
): number => {
	const spot = (t: number, s: number, c: number) =>
		X[t * N3 + SIDES[s]![2] * 3 + c]!;
	const off = (a: number, b: number, s: number) =>
		Math.sqrt(
			(spot(a, s, 0) - spot(b, s, 0)) ** 2 +
				(spot(a, s, 1) - spot(b, s, 1)) ** 2,
		);
	let foot = was;
	for (let t = past; t < last; t++) {
		if (!on(t)) {
			foot = -1;
			continue;
		}
		let end = t;
		while (end + 1 < last && on(end + 1)) {
			end++;
		}
		if (foot < 0) {
			let least = Infinity;
			for (const s of [0, 1]) {
				if (!down[t * 2 + s] || !down[(t - 1) * 2 + s]) {
					continue;
				}
				let far = 0;
				for (let k = t; k <= end; k++) {
					far += off(k, t - 1, s);
				}
				if (far < least) {
					least = far;
					foot = s;
				}
			}
			if (foot < 0) {
				continue;
			}
		}
		const pts = SIDES[foot]!.slice(2);
		const by = pts.map((p) =>
			[0, 1, 2].map(
				(c) => X[(t - 1) * N3 + p * 3 + c]! - X[end * N3 + p * 3 + c]!,
			),
		);
		for (let k = t; k <= end; k++) {
			down[k * 2 + foot] = 1;
			for (const p of pts) {
				for (let c = 0; c < 3; c++) {
					X[k * N3 + p * 3 + c] = X[(t - 1) * N3 + p * 3 + c]!;
				}
			}
		}
		for (let k = end + 1; k < Math.min(last, end + 1 + FREED); k++) {
			const u = (k - end) / (FREED + 1);
			const w = 1 - u * u * (3 - 2 * u);
			down[k * 2 + foot] = 0;
			for (const [i, p] of pts.entries()) {
				for (let c = 0; c < 3; c++) {
					X[k * N3 + p * 3 + c] = X[k * N3 + p * 3 + c]! + by[i]![c]! * w;
				}
			}
		}
		t = end;
	}
	return last > past && on(last - 1) ? foot : -1;
};

// HIS FEET STAY WHERE THEY COME DOWN. The network says when each is down, and
// has it stand still but for an inch or so: held where it stands, his leg bent
// to it - his hips a little lower where it wouldn't reach - and let go over so
// many frames. `X`, frames of N3; those up to `past`, and from `last` on, are his
// already, and stay as they are. `down`: right, left a frame.
const EASE = 4;
// (One that goes further than this is not one stand but two.)
const TRAVELS = 1;
const SOLE = 0.08;
// (His knee so far ahead of the line from his hip to his ankle, at the least.)
const KNEE_AHEAD = 0.12;
const SIDES = [
	[7, 9, 11, 13, 15],
	[6, 8, 10, 12, 14],
] as const;
const middle = (v: number[]): number => {
	v.sort((a, b) => a - b);
	const n = v.length;
	return n % 2 ? v[(n - 1) / 2]! : (v[n / 2 - 1]! + v[n / 2]!) / 2;
};
const eased = (gap: number): number =>
	gap >= EASE ? 0 : (1 - gap / EASE) ** 2 * (1 + (2 * gap) / EASE);
// A FOOT ON ITS WAY IS OFF THE FLOOR, his heel up: at 3 ft/s real men's (film,
// markers) goes about an inch over it with his heel at 2, at 12 an inch and a
// half with his heel at 5. One flat on the floor and going is a man on skates.
// `goes`, ft a frame. (Turned up about his toes; toes up instead, his heel may
// be down.)
const LOW = 0.05;
export const clearOf = (Q: Float64Array, at: number, goes: number): void => {
	const low = LOW + Math.min(0.15, 0.13 * goes);
	const high = low + Math.min(0.3, 0.75 * goes);
	const [toe, heel] = [Q[at + 5]!, Q[at + 8]!];
	const x = Q[at + 3]! - Q[at + 6]!;
	const y = Q[at + 4]! - Q[at + 7]!;
	const flat = Math.sqrt(x * x + y * y);
	const more = high - Math.max(toe, heel);
	if (more > 0 && flat > 0.2) {
		const sin = Math.min(0.5, more / flat);
		const cos = Math.sqrt(1 - sin * sin);
		for (const p of [0, 6]) {
			const back =
				((Q[at + 3]! - Q[at + p]!) * x + (Q[at + 4]! - Q[at + p + 1]!) * y) /
				flat;
			const up = Q[at + p + 2]! - toe;
			const by = back - (back * cos - up * sin);
			Q[at + p] = Q[at + p]! + (x / flat) * by;
			Q[at + p + 1] = Q[at + p + 1]! + (y / flat) * by;
			Q[at + p + 2] = toe + up * cos + back * sin;
		}
	}
	const under = low - Math.min(toe, Q[at + 8]!);
	if (under > 0) {
		for (let p = 0; p < 3; p++) {
			Q[at + p * 3 + 2] = Q[at + p * 3 + 2]! + under;
		}
	}
};
export const feetHeld = (
	X: Float64Array,
	down: Uint8Array,
	n: number,
	past: number,
	last = n,
): void => {
	for (let t = past; t < last; t++) {
		toLength(X, t * N3);
	}
	const goes = SIDES.map(([, , ank, toe, heel], s) => {
		const pts = [ank, toe, heel];
		// (Where each of the three is held or goes to, a frame.)
		const Q = new Float64Array(n * 9);
		for (let t = 0; t < n; t++) {
			for (let p = 0; p < 3; p++) {
				for (let c = 0; c < 3; c++) {
					Q[t * 9 + p * 3 + c] = X[t * N3 + pts[p]! * 3 + c]!;
				}
			}
		}
		const P = Q.slice();
		const held = new Uint8Array(n);
		const mid = (t: number, c: number) =>
			(P[t * 9 + c]! + P[t * 9 + 3 + c]! + P[t * 9 + 6 + c]!) / 3;
		const stand = (a: number, b: number) => {
			if (b < past || a >= last || b - a < 1) {
				return;
			}
			const fix = new Float64Array(9);
			for (let i = 0; i < 9; i++) {
				if (a < past) {
					// (Down already: there.)
					fix[i] = P[(past - 1) * 9 + i]!;
				} else if (b >= last) {
					// (Down there as he is the game's again.)
					fix[i] = P[last * 9 + i]!;
				} else {
					const v: number[] = [];
					for (let t = a; t <= b; t++) {
						v.push(P[t * 9 + i]!);
					}
					fix[i] = middle(v);
				}
			}
			const lo = Math.min(fix[5]!, fix[8]!) - SOLE;
			const by = a < past || b >= last ? 0 : Math.max(-0.4, Math.min(0.4, lo));
			// (Down all the way from the one to the other: over from where he had it
			// to where the game does.)
			const over = a < past && b >= last;
			for (let t = Math.max(past, a); t <= Math.min(b, last - 1); t++) {
				held[t] = 1;
				const u = over ? (t - past + 1) / (last - past + 1) : 0;
				for (let i = 0; i < 9; i++) {
					Q[t * 9 + i] =
						fix[i]! -
						(i % 3 === 2 ? by : 0) +
						(over ? (P[last * 9 + i]! - fix[i]!) * u : 0);
				}
			}
		};
		for (let i = 0; i < n; i++) {
			if (!down[i * 2 + s]) {
				continue;
			}
			let j = i;
			while (j + 1 < n && down[(j + 1) * 2 + s]) {
				j++;
			}
			let a = i;
			// (Down in one frame only, as at a sprint: in the one before it or after
			// it too, whichever it has gone less from.)
			if (j === i && i >= past && i < last) {
				const gone = (t: number) =>
					t < past || t >= last
						? Infinity
						: Math.sqrt(
								(mid(t, 0) - mid(i, 0)) ** 2 + (mid(t, 1) - mid(i, 1)) ** 2,
							);
				const next = gone(i - 1) < gone(i + 1) ? i - 1 : i + 1;
				if (gone(next) < TRAVELS && !held[next]) {
					a = Math.min(i, next);
					j = Math.max(i, next);
					down[next * 2 + s] = 1;
				}
			}
			let [x0, x1, y0, y1] = [mid(a, 0), mid(a, 0), mid(a, 1), mid(a, 1)];
			for (let b = a + 1; b <= j; b++) {
				const [x, y] = [mid(b, 0), mid(b, 1)];
				x0 = Math.min(x0, x);
				x1 = Math.max(x1, x);
				y0 = Math.min(y0, y);
				y1 = Math.max(y1, y);
				if (Math.max(x1 - x0, y1 - y0) > TRAVELS) {
					// (Off the floor from the one to the other: a step.)
					const step = b - 1 > a + 1 && b < last && b - 1 >= past;
					stand(a, step ? b - 2 : b - 1);
					if (step) {
						down[(b - 1) * 2 + s] = 0;
						down[b * 2 + s] = 0;
						b++;
					}
					a = b;
					const at = Math.min(b, j);
					[x0, y0] = [mid(at, 0), mid(at, 1)];
					[x1, y1] = [x0, y0];
				}
			}
			if (a <= j) {
				stand(a, j);
			}
			i = j;
		}
		for (let t = past; t < last; t++) {
			if (held[t]) {
				continue;
			}
			for (const step of [-1, 1]) {
				for (let g = 1; g < EASE; g++) {
					const k = t + g * step;
					if (k < past || k >= n) {
						break;
					}
					if (held[k]) {
						const w = eased(g) / 3;
						for (let c = 0; c < 3; c++) {
							let off = 0;
							for (let p = 0; p < 3; p++) {
								off += Q[k * 9 + p * 3 + c]! - P[k * 9 + p * 3 + c]!;
							}
							for (let p = 0; p < 3; p++) {
								Q[t * 9 + p * 3 + c] = Q[t * 9 + p * 3 + c]! + off * w;
							}
						}
						break;
					}
				}
			}
			const [i, j] = [Math.max(0, t - 1), Math.min(n - 1, t + 1)];
			const goes = Math.sqrt(
				((mid(j, 0) - mid(i, 0)) / (j - i)) ** 2 +
					((mid(j, 1) - mid(i, 1)) / (j - i)) ** 2,
			);
			clearOf(Q, t * 9, goes);
		}
		return Q;
	});
	// (His hips down as far as the longer reach asks.)
	const need = new Float64Array(n);
	const full = ((THIGH + SHIN) * 0.985) ** 2;
	for (const [s, [hip]] of SIDES.entries()) {
		const Q = goes[s]!;
		for (let t = past; t < last; t++) {
			const h = t * N3 + hip * 3;
			const x = X[h]! - Q[t * 9]!;
			const y = X[h + 1]! - Q[t * 9 + 1]!;
			const z = X[h + 2]! - Q[t * 9 + 2]!;
			if (z > 0) {
				need[t] = Math.max(
					need[t]!,
					z - Math.sqrt(Math.max(full - x * x - y * y, 0.01)),
				);
			}
		}
	}
	const most = need.map((v, t) =>
		Math.max(v, need[t - 1] ?? 0, need[t + 1] ?? 0),
	);
	const NEAR = [0.399, 0.242, 0.054, 0.0044];
	for (let t = past; t < last; t++) {
		let d = 0;
		for (let g = -3; g <= 3; g++) {
			d += NEAR[Math.abs(g)]! * most[Math.max(0, Math.min(n - 1, t + g))]!;
		}
		d = Math.min(0.35, d);
		for (let p = 0; p < POINTS; p++) {
			if (p < 10 || p > 15) {
				X[t * N3 + p * 3 + 2] = X[t * N3 + p * 3 + 2]! - d;
			}
		}
		for (const [s, [hip, knee, ank, toe, heel]] of SIDES.entries()) {
			const Q = goes[s]!;
			const at = t * N3;
			const h = at + hip * 3;
			const k = at + knee * 3;
			const f = t * 9;
			const dx = Q[f]! - X[h]!;
			const dy = Q[f + 1]! - X[h + 1]!;
			const dz = Q[f + 2]! - X[h + 2]!;
			const long = Math.max(1e-6, Math.sqrt(dx * dx + dy * dy + dz * dz));
			const go = Math.max(1e-3, Math.min((THIGH + SHIN) * 0.998, long));
			const [ux, uy, uz] = [dx / long, dy / long, dz / long];
			const along = (THIGH * THIGH - SHIN * SHIN + go * go) / (2 * go);
			const out = Math.sqrt(Math.max(0, THIGH * THIGH - along * along));
			let px = X[k]! - X[h]!;
			let py = X[k + 1]! - X[h + 1]!;
			let pz = X[k + 2]! - X[h + 2]!;
			const on = px * ux + py * uy + pz * uz;
			px -= on * ux;
			py -= on * uy;
			pz -= on * uz;
			// (A knee bends one way, however nearly straight: ahead, the way his
			// hips and his toes go.)
			const face = facingOf(X, at);
			const toes = [Q[f + 3]! - Q[f]!, Q[f + 4]! - Q[f + 1]!] as const;
			const flat = Math.max(
				0.2,
				Math.sqrt(toes[0] * toes[0] + toes[1] * toes[1]),
			);
			const wx = Math.cos(face) + toes[0] / flat;
			const wy = Math.sin(face) + toes[1] / flat;
			const up = wx * ux + wy * uy;
			const [ax, ay, az] = [wx - up * ux, wy - up * uy, -up * uz];
			const ahead = Math.sqrt(ax * ax + ay * ay + az * az);
			if (ahead > 0.3) {
				const is = (px * ax + py * ay + pz * az) / ahead;
				const more = Math.max(0, KNEE_AHEAD - is) / ahead;
				px += ax * more;
				py += ay * more;
				pz += az * more;
			}
			const pl = Math.max(1e-4, Math.sqrt(px * px + py * py + pz * pz));
			X[k] = X[h]! + ux * along + (px / pl) * out;
			X[k + 1] = X[h + 1]! + uy * along + (py / pl) * out;
			X[k + 2] = X[h + 2]! + uz * along + (pz / pl) * out;
			const end = [X[h]! + ux * go, X[h + 1]! + uy * go, X[h + 2]! + uz * go];
			for (let c = 0; c < 3; c++) {
				const by = end[c]! - Q[f + c]!;
				X[at + ank * 3 + c] = end[c]!;
				X[at + toe * 3 + c] = Q[f + 3 + c]! + by;
				X[at + heel * 3 + c] = Q[f + 6 + c]! + by;
			}
		}
	}
};
