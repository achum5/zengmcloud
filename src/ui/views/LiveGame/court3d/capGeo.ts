import { CAST, type HeadCast } from "./headCast.ts";
import { HEAD_POINT, type HeadDeep } from "./headGeo.ts";

// A CAP ON HIS HEAD WITH DEPTH - a draft pick's (see capHead.ts): its crown
// a shell over his head and hair from its band up (drawn from his head's
// own mesh, stood off it - see gpu/heads3d.ts CAP_VERT), and its peak a
// plate of its own out in front of his brow (capPeak), its shade over his
// eyes (see gpu/heads3d.ts VERT). In faces.js units, as his head's points
// are: from the middle of his face (headGeo.ts HEAD_MID), across, down his
// drawing and out of it toward whoever looks at it.
export const CAP = {
	// Where its band goes round his head: so far up from the middle of his
	// face over his brow, over his ears, and low at the back of his skull -
	// round from the middle of his head's depth (so far back of the middle
	// of his face).
	band: { front: -62, side: -42, back: -5 },
	mid: -8,
	// How far off his head and hair the crown stands: at its band, and from
	// so far up over it.
	hug: 3,
	stand: 9,
	rise: 45,
	// The peak: so long out in front of his brow; tipped down so much at its
	// tip and round down at its sides so much; so thick; round his head to
	// so far each side (radians).
	peak: { long: 128, droop: 15, curl: 9, thick: 3, round: 1.32 },
	// The gap over its strap at the back: so wide each side of the middle,
	// and so high over the band.
	gap: { wide: 26, tall: 24 },
	// Its front (in its crown's color) round to so far (radians) each way;
	// its panels behind.
	front: 1.75,
	// Its button on top: where it faces within so much of straight up (the
	// cosine of the angle).
	button: 0.9965,
	// His team's logo on the front of its crown: its middle so far up, at
	// most so wide and so tall.
	crest: { y: -122, w: 80, h: 56 },
} as const;

// (The band: a curve round his head, `a` round from his front - radians.)
const B1 = (CAP.band.front - CAP.band.back) / 2;
const B2 = ((CAP.band.front + CAP.band.back) / 2 - CAP.band.side) / 2;
const B0 = CAP.band.side + B2;
export const capBand = (a: number) =>
	B0 + B1 * Math.cos(a) + B2 * Math.cos(2 * a);
const f = (x: number) => (Number.isInteger(x) ? `${x}.0` : `${x}`);
export const CAP_BAND_GLSL = `
float capAround(vec3 q) {
	return atan(q.x, q.z - ${f(CAP.mid)});
}
float capBand(float a) {
	return ${f(B0)} + ${f(B1)} * cos(a) + ${f(B2)} * cos(2.0 * a);
}
`;

// How far out the peak stands from his head, of its length, `t` of the way
// round it (-1 to 1).
export const peakOut = (t: number) =>
	Math.cos((Math.min(1, Math.abs(t)) * Math.PI) / 2) ** 0.8;
export const PEAK_OUT_GLSL = `
float peakOut(float t) {
	return pow(cos(min(1.0, abs(t)) * ${f(Math.PI / 2)}), 0.8);
}
`;

// (Kinds of the peak's points, where his head's have their back - see
// headGeo.ts HEAD_POINT: the top of it, and under it.)
export const PEAK_TOP = -2;
export const PEAK_UNDER = -3;

// THE PEAK: a plate out in front of his brow from his head - as far round
// it as its band is from there - its top and its underside, and its edge
// between; points as his head's are (HEAD_POINT: where, which way it
// faces, then across and out along it, and its kind).
export const capPeak = (
	deep: HeadDeep,
): { points: Float32Array; idx: Uint16Array } => peakOf(capReach(deep));
// How far out his head is at its band, each way round (bins over the
// peak's reach) - its furthest point there. (Kept of him, where his meshes
// are not: a champion's cap goes on once a game is won - see gpu/heads3d.ts
// HeadDrawn `cap`.)
const BINS = 24;
export const capReach = (deep: HeadDeep): Float32Array => {
	const P = CAP.peak;
	const reach = new Float32Array(BINS + 1);
	const pts = deep.meshes[0]!.points;
	for (let i = 0; i < pts.length; i += HEAD_POINT) {
		const x = pts[i]!;
		const y = pts[i + 1]!;
		const z = pts[i + 2]! - CAP.mid;
		const a = Math.atan2(x, z);
		if (Math.abs(a) > P.round + 0.15 || Math.abs(y - capBand(a)) > 9) {
			continue;
		}
		const k = Math.round(((a / P.round + 1) / 2) * BINS);
		if (k >= 0 && k <= BINS) {
			reach[k] = Math.max(reach[k]!, Math.hypot(x, z));
		}
	}
	// (Where none were found, as the nearest that were; none at all, a head
	// as round as most.)
	const found = [...reach].filter((r) => r > 0);
	const most = found.length > 0 ? Math.max(...found) : 125;
	for (let k = 0; k <= BINS; k++) {
		if (reach[k]! > 0) {
			continue;
		}
		let near = most;
		for (let d = 1; d <= BINS; d++) {
			const r = reach[k - d] || reach[k + d];
			if (r) {
				near = r;
				break;
			}
		}
		reach[k] = near;
	}
	return reach;
};
export const peakOf = (
	reach: Float32Array,
): { points: Float32Array; idx: Uint16Array } => {
	const P = CAP.peak;
	const reachAt = (t: number) => {
		const u = ((t + 1) / 2) * BINS;
		const k = Math.min(BINS - 1, Math.floor(u));
		const w = u - k;
		// (Smoothed: over its neighbors too.)
		const at = (j: number) => {
			const c = Math.min(BINS, Math.max(0, j));
			const l = Math.min(BINS, Math.max(0, j - 1));
			const r = Math.min(BINS, Math.max(0, j + 1));
			return (reach[l]! + 2 * reach[c]! + reach[r]!) / 4;
		};
		return at(k) * (1 - w) + at(k + 1) * w;
	};
	// Round it (`t`, -1 to 1), out along it (`s`, 0 to 1).
	const ROUND = 20;
	const OUT = 5;
	const where = (t: number, s: number, under: boolean) => {
		const a = t * P.round;
		// (Its root tucked in under the crown's edge.)
		const r = reachAt(t) + CAP.hug - 3 * (1 - s);
		const ix = Math.sin(a) * r;
		const iz = CAP.mid + Math.cos(a) * r;
		const out = P.long * peakOut(t);
		const x = ix * (1 + 0.06 * s * peakOut(t));
		const z = iz + out * s;
		const y =
			capBand(a) -
			1.5 +
			P.droop * s ** 1.3 * peakOut(t) +
			P.curl * t * t * s +
			(under ? P.thick : 0);
		return [x, y, z] as const;
	};
	const rows = (ROUND + 1) * (OUT + 1);
	const points = new Float32Array(rows * 2 * HEAD_POINT);
	for (let side = 0; side < 2; side++) {
		for (let i = 0; i <= ROUND; i++) {
			const t = (i / ROUND) * 2 - 1;
			for (let j = 0; j <= OUT; j++) {
				const s = j / OUT;
				const o = (side * rows + i * (OUT + 1) + j) * HEAD_POINT;
				points.set(where(t, s, side === 1), o);
				points[o + 6] = (t + 1) / 2;
				points[o + 7] = s;
				points[o + 10] = side === 0 ? PEAK_TOP : PEAK_UNDER;
			}
		}
	}
	const idx: number[] = [];
	const at = (side: number, i: number, j: number) =>
		side * rows + i * (OUT + 1) + j;
	for (let i = 0; i < ROUND; i++) {
		for (let j = 0; j < OUT; j++) {
			for (let side = 0; side < 2; side++) {
				const a = at(side, i, j);
				const b = at(side, i + 1, j);
				const c = at(side, i + 1, j + 1);
				const d = at(side, i, j + 1);
				if (side === 0) {
					idx.push(a, b, c, a, c, d);
				} else {
					idx.push(c, b, a, d, c, a);
				}
			}
		}
		// Its edge: the top's to the underside's.
		const a = at(0, i, OUT);
		const b = at(0, i + 1, OUT);
		const c = at(1, i + 1, OUT);
		const d = at(1, i, OUT);
		idx.push(a, d, c, a, c, b);
	}
	// Which way each point faces: as its faces do (its top up, its
	// underside down - whichever way round they were made).
	const n = new Float32Array(rows * 2 * 3);
	for (let k = 0; k < idx.length; k += 3) {
		const [p, q, r] = [idx[k]!, idx[k + 1]!, idx[k + 2]!];
		const v = (u: number, e: number) => points[u * HEAD_POINT + e]!;
		const ux = v(q, 0) - v(p, 0);
		const uy = v(q, 1) - v(p, 1);
		const uz = v(q, 2) - v(p, 2);
		const wx = v(r, 0) - v(p, 0);
		const wy = v(r, 1) - v(p, 1);
		const wz = v(r, 2) - v(p, 2);
		const nx = uy * wz - uz * wy;
		const ny = uz * wx - ux * wz;
		const nz = ux * wy - uy * wx;
		for (const u of [p, q, r]) {
			n[u * 3]! += nx;
			n[u * 3 + 1]! += ny;
			n[u * 3 + 2]! += nz;
		}
	}
	for (let u = 0; u < rows * 2; u++) {
		let nx = n[u * 3]!;
		let ny = n[u * 3 + 1]!;
		let nz = n[u * 3 + 2]!;
		const l = Math.hypot(nx, ny, nz) || 1;
		nx /= l;
		ny /= l;
		nz /= l;
		// (Down his drawing is +y: the top of it faces -y.)
		if ((u < rows ? -ny : ny) < 0) {
			nx = -nx;
			ny = -ny;
			nz = -nz;
		}
		points.set([nx, ny, nz], u * HEAD_POINT + 3);
	}
	return { points, idx: new Uint16Array(idx) };
};

// A CAP ON A HEAD SEEN SMALL (see headCast.ts), nobody's head as made wanted
// for it: a cast is his hair's outline as it stands, every lock of it, and a
// cap presses that down. So its crown is a shell over a skull of his size,
// his cast's hair over the band pressed in under it, what is under the band
// (his sides, his nape) as it was.
// (The skull at the band, all the way round from his front: measured off a
// bald head's cast - and its top.)
const SKULL = {
	r: [142.4, -2.2, 21.75, 0, 3.4],
	top: -201,
	most: 1.1,
} as const;
const skullAt = (a: number) =>
	SKULL.r.reduce<number>((sum, c, k) => sum + c * Math.cos(k * a), 0);
// (How square its shoulders are: 2 an egg's.)
const CROWN = 2.25;
// (His hair kept in so much of the way out to the shell.)
const PRESSED = 0.97;
const crownOn = (cast: HeadCast) => {
	const { unit } = CAST;
	const P = cast.points;
	// (How much bigger than that skull he is there, his hair on: what most of
	// him round the band is, a thick head of it pressed in.)
	const over: number[] = [];
	for (let i = 0; i < P.length; i += 4) {
		const x = P[i]! / unit;
		const y = P[i + 1]! / unit;
		const z = P[i + 2]! / unit - CAP.mid;
		const a = Math.atan2(x, z);
		const up = capBand(a) - y;
		if (up > 2 && up < 22) {
			over.push(Math.hypot(x, z) / skullAt(a));
		}
	}
	over.sort((p, q) => p - q);
	const size = Math.max(
		1,
		Math.min(SKULL.most, over[Math.floor(over.length / 2)] ?? 1),
	);
	return {
		round: (a: number) => skullAt(a) * size,
		tall: (a: number) => capBand(a) - SKULL.top * (1 + (size - 1) / 2),
	};
};
const ROUND_CROWN = 28;
const UP_CROWN = 8;
export const capOnCast = (cast: HeadCast) => {
	const { unit } = CAST;
	const { round, tall } = crownOn(cast);
	// His hair pressed in.
	const pts = cast.points.slice();
	for (let i = 0; i < pts.length; i += 4) {
		const x = pts[i]! / unit;
		const y = pts[i + 1]! / unit;
		const z = pts[i + 2]! / unit - CAP.mid;
		const a = Math.atan2(x, z);
		const up = capBand(a) - y;
		if (up <= 0) {
			continue;
		}
		const out =
			((Math.hypot(x, z) / round(a)) ** CROWN + (up / tall(a)) ** CROWN) **
			(1 / CROWN);
		if (out > PRESSED) {
			const k = PRESSED / out;
			pts[i] = Math.round(x * k * unit);
			pts[i + 1] = Math.round((capBand(a) - up * k) * unit);
			pts[i + 2] = Math.round((z * k + CAP.mid) * unit);
		}
	}
	// The crown: rings up it from just under the band (cut off there: see
	// gpu/heads3d.ts CAP_FRAG).
	const row = ROUND_CROWN + 1;
	const points = new Float32Array(row * (UP_CROWN + 1) * HEAD_POINT);
	for (let j = 0; j <= UP_CROWN; j++) {
		const t = ((j / UP_CROWN) * 1.06 - 0.06) * (Math.PI / 2);
		// (So far out and up of its reach and its height.)
		const l =
			(Math.abs(Math.cos(t)) ** CROWN + Math.abs(Math.sin(t)) ** CROWN) **
			(1 / CROWN);
		const out = Math.cos(t) / l;
		const up = Math.sin(t) / l;
		for (let i = 0; i <= ROUND_CROWN; i++) {
			const a = (i / ROUND_CROWN) * 2 * Math.PI - Math.PI;
			const r = round(a);
			const h = tall(a);
			const o = (j * row + i) * HEAD_POINT;
			points[o] = Math.sin(a) * r * out;
			points[o + 1] = capBand(a) - h * up;
			points[o + 2] = CAP.mid + Math.cos(a) * r * out;
			// (Which way it faces: as steep as its curve is there, turned as
			// much as his skull's round is.)
			const turn = (round(a + 0.05) - round(a - 0.05)) / 0.1 / r;
			const side = out ** (CROWN - 1) / r;
			const nx = (Math.sin(a) - Math.cos(a) * turn) * side;
			const nz = (Math.cos(a) + Math.sin(a) * turn) * side;
			const ny = -(Math.sign(up) * Math.abs(up) ** (CROWN - 1)) / h;
			const n = Math.hypot(nx, ny, nz) || 1;
			points[o + 3] = nx / n;
			points[o + 4] = ny / n;
			points[o + 5] = nz / n;
		}
	}
	const idx: number[] = [];
	for (let j = 0; j < UP_CROWN; j++) {
		for (let i = 0; i < ROUND_CROWN; i++) {
			const a = j * row + i;
			const d = a + row;
			idx.push(a, d + 1, a + 1);
			if (j < UP_CROWN - 1) {
				idx.push(a, d, d + 1);
			}
		}
	}
	const reach = new Float32Array(BINS + 1).map((_, k) =>
		round(((k / BINS) * 2 - 1) * CAP.peak.round),
	);
	return {
		under: { ...cast, points: pts },
		points,
		idx: new Uint16Array(idx),
		peak: peakOf(reach),
	};
};
