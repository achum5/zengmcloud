// WHERE EACH POINT OF HIS JERSEY AND SHORTS IS ON HIS TEAM'S PICTURE, round
// him (see kitArt.ts: its panels - his right side, his front, his left side,
// his back - are one strip, all the way round). Worked out once, on the
// uniform as it was cut (see Mesh.paint), and carried by the cloth: however
// he moves, what is printed on it stays where it is printed.
//
// Till 2026-12-22 it was found for each pixel of him from where the pixel
// was, as if the uniform were an oval tube round him: past the tube - his
// ribs, the outside of each leg of his shorts - one column of the picture
// ran on to its edge (a pinstripe there a solid patch), and where his seat
// is painted as his trunk and his shorts' legs as his thighs, the two of
// them did not meet.
//
// Flat across the middle of his front and his back, as his number and his
// name lie; from there round the cloth itself, out to where his sides
// begin; and so far round for each part of a side.
import { ART_PANELS, ART_W, type ArtWrap } from "./kitArt.ts";

const FRONT_AT = ART_PANELS.front.x + ART_PANELS.front.w / 2;
const HALF = ART_PANELS.front.w / 2;
const SIDE = ART_PANELS.right.w / 2;
// (From here out across his front - of half its panel - round the cloth and
// no more flat; all of it from there.)
export const FLAT = [0.5, 0.75] as const;
// His jersey has no sides over his armholes: its front and its back meet on
// his shoulders. Where they end, up his spine (of his torso), and from where
// on up to that his front and his back flatten.
export const SIDES_END = 0.716;
const FLATTENS = 0.6;

const LEVELS = 24;
const WAYS = 60;

const smooth = (a: number, b: number, x: number) => {
	const t = Math.min(1, Math.max(0, (x - a) / (b - a)));
	return t * t * (3 - 2 * t);
};

// `points`: up him, to his left and forward, three to a point (heights, from
// his hips' middle, his legs straight down); `wrap`: how the picture wraps
// round him (heights); `sidesEnd`: how far up him they do, if they do (see
// SIDES_END). Out: how far round the picture each is, of all the way (from
// its left edge: 0 - 1).
export const printRound = (
	points: ArrayLike<number>,
	wrap: Pick<ArtWrap, "a" | "b" | "turn" | "frontS">,
	sidesEnd?: { at: number; from: number },
): Float32Array => {
	const n = points.length / 3;
	let low = Infinity;
	let high = -Infinity;
	for (let i = 0; i < n; i++) {
		low = Math.min(low, points[i * 3]!);
		high = Math.max(high, points[i * 3]!);
	}
	const tall = Math.max(1e-6, high - low);

	// How far out the cloth is, by how high and which way (his left and his
	// right alike): the points on it shared out among the places near them -
	// the outermost of them, not the inside of a leg.
	const W = WAYS + 1;
	const sum = new Float64Array(LEVELS * W);
	const much = new Float64Array(LEVELS * W);
	for (let i = 0; i < n; i++) {
		const s = Math.abs(points[i * 3 + 1]!);
		const f = points[i * 3 + 2]!;
		const r = Math.hypot(s, f);
		const y = ((points[i * 3]! - low) / tall) * (LEVELS - 1);
		const x = (Math.atan2(s, f) / Math.PI) * WAYS;
		const y0 = Math.min(LEVELS - 2, Math.floor(y));
		const x0 = Math.min(WAYS - 1, Math.floor(x));
		const out = (r / wrap.a) ** 8;
		for (let k = 0; k < 4; k++) {
			const w =
				(k & 1 ? x - x0 : 1 - x + x0) * (k & 2 ? y - y0 : 1 - y + y0) * out;
			const o = (y0 + (k >> 1)) * W + x0 + (k & 1);
			sum[o]! += w * r;
			much[o]! += w;
		}
	}
	// (Smoothed, and the places with none on them filled from round them.)
	const spread = (
		v: Float64Array,
		wide: number,
		step: number,
		long: number,
	) => {
		const was = v.slice();
		const reach = wide * 3;
		for (let o = 0; o < v.length; o++) {
			const at = Math.floor(o / step) % long;
			let t = 0;
			for (let d = -reach; d <= reach; d++) {
				// (Round past his middle, front or back, his other side.)
				let q = at + d;
				if (step === 1) {
					q = q < 0 ? -q : q >= long ? 2 * (long - 1) - q : q;
				} else if (q < 0 || q >= long) {
					continue;
				}
				t += was[o + (q - at) * step]! * Math.exp(-0.5 * (d / wide) ** 2);
			}
			v[o] = t;
		}
	};
	for (const v of [sum, much]) {
		spread(v, 2, 1, W);
		spread(v, 1, W, LEVELS);
	}
	const outAt = (level: number, way: number) => {
		for (let d = 0; d < LEVELS; d++) {
			for (const l of [level - d, level + d]) {
				const m = much[l * W + way];
				if (l >= 0 && l < LEVELS && m! > 1e-9) {
					return sum[l * W + way]! / m!;
				}
			}
		}
		return wrap.a;
	};

	// How far round the picture from the middle of his front each of those
	// places is (its own pixels, of ART_W).
	const edge = Math.atan2(
		wrap.a * Math.sin(wrap.turn),
		wrap.b * Math.cos(wrap.turn),
	);
	const middle = FLAT[0] * wrap.frontS;
	const FINE = 4;
	const round = new Float64Array(LEVELS * W);
	for (let l = 0; l < LEVELS; l++) {
		const R = Array.from({ length: W }, (_, k) => outAt(l, k));
		// (So far along it between two ways round him.)
		const steps = WAYS * FINE;
		const flat = new Float64Array(steps + 1);
		const along = new Float64Array(steps + 1);
		let s0 = 0;
		let f0 = R[0]!;
		for (let k = 1; k <= steps; k++) {
			const at = k / FINE;
			const a = Math.min(WAYS - 1, Math.floor(at));
			const r = R[a]! + (R[a + 1]! - R[a]!) * (at - a);
			const way = (k / steps) * Math.PI;
			const s = r * Math.sin(way);
			const f = r * Math.cos(way);
			const long = Math.hypot(s - s0, f - f0);
			const bent = smooth(FLAT[0], FLAT[1], Math.max(s, s0) / wrap.frontS);
			flat[k] = flat[k - 1]! + Math.abs(s - s0) * (1 - bent) + long * bent;
			along[k] = along[k - 1]! + long;
			s0 = s;
			f0 = f;
		}
		const on = (v: Float64Array, way: number) => {
			const at = Math.min(steps, Math.max(0, (way / Math.PI) * steps));
			const a = Math.min(steps - 1, Math.floor(at));
			return v[a]! + (v[a + 1]! - v[a]!) * (at - a);
		};
		// (Its middle as wide as it is flat, the rest wider or narrower the
		// further out, to reach the edge.)
		const across = (d: number, all: number) => {
			if (d <= middle) {
				return (HALF * d) / wrap.frontS;
			}
			const rest = HALF * (1 - FLAT[0]);
			const z = (d - middle) / (all - middle);
			const q = Math.min(1.8, (HALF * (all - middle)) / wrap.frontS / rest);
			return HALF * FLAT[0] + rest * (q * z - (q - 1) * z * z);
		};
		const front = on(flat, edge);
		const back = on(flat, Math.PI) - on(flat, Math.PI - edge);
		for (let k = 0; k <= WAYS; k++) {
			const way = (k / WAYS) * Math.PI;
			let to;
			if (way <= edge) {
				to = across(on(flat, way), front);
			} else if (way >= Math.PI - edge) {
				to = ART_W / 2 - across(on(flat, Math.PI) - on(flat, way), back);
			} else {
				// (The seam down his side the middle of it.)
				const a = way < Math.PI / 2 ? edge : Math.PI / 2;
				const b = way < Math.PI / 2 ? Math.PI / 2 : Math.PI - edge;
				const from = on(along, a);
				to =
					HALF +
					SIDE *
						((way < Math.PI / 2 ? 0 : 1) +
							(on(along, way) - from) / (on(along, b) - from));
			}
			round[l * W + k] = to;
		}
	}

	const out = new Float32Array(n);
	for (let i = 0; i < n; i++) {
		const u = points[i * 3]!;
		const side = points[i * 3 + 1]!;
		const s = Math.abs(side);
		const f = points[i * 3 + 2]!;
		const way = Math.atan2(s, f);
		const y = ((u - low) / tall) * (LEVELS - 1);
		const x = (way / Math.PI) * WAYS;
		const y0 = Math.min(LEVELS - 2, Math.floor(y));
		const x0 = Math.min(WAYS - 1, Math.floor(x));
		let to = 0;
		for (let k = 0; k < 4; k++) {
			to +=
				(k & 1 ? x - x0 : 1 - x + x0) *
				(k & 2 ? y - y0 : 1 - y + y0) *
				round[(y0 + (k >> 1)) * W + x0 + (k & 1)]!;
		}
		const level = HALF * Math.min(1, s / wrap.frontS);
		const flat = f >= 0 ? level : ART_W / 2 - level;
		if (sidesEnd && u >= sidesEnd.at) {
			to = flat;
		} else {
			// (Of his shorts, the insides of their legs too.)
			to = flat + (to - flat) * smooth(FLAT[0], FLAT[1], s / wrap.frontS);
			if (sidesEnd && (way <= edge || way >= Math.PI - edge)) {
				to += (flat - to) * smooth(sidesEnd.from, sidesEnd.at, u);
			}
		}
		const at = (FRONT_AT + (side < 0 ? -to : to)) / ART_W;
		out[i] = at - Math.floor(at);
	}
	return out;
};
export const sidesEndOf = (torso: number) => ({
	at: SIDES_END * torso,
	from: FLATTENS * torso,
});
