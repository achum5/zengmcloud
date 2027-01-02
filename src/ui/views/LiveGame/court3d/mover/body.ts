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
// (So much of a frame past the last it is down in a foot is still, and that long before
// the first: see men.ts selfAt.)
export const STAYS = 0.35;
const THIGH = 1.5709;
const SHIN = 1.4794;

// Which way he faces: square to his hips, and a bit to his shoulders.
export const facingOf = (X: ArrayLike<number>, at: number): number => {
	const hx = X[at + 18]! - X[at + 21]!;
	const hy = X[at + 19]! - X[at + 22]!;
	const h = Math.max(1e-6, Math.sqrt(hx * hx + hy * hy));
	const sx = X[at]! - X[at + 3]!;
	const sy = X[at + 1]! - X[at + 4]!;
	const s = Math.max(1e-6, Math.sqrt(sx * sx + sy * sy));
	return Math.atan2(-(hx / h + 0.6 * (sx / s)), hy / h + 0.6 * (sy / s));
};

// Every bone as long as it is, the way it goes - the frame at `at`.
const OLD = new Float64Array(N3);
export const toLength = (X: Float64Array, at: number): void => {
	for (let i = 0; i < N3; i++) {
		OLD[i] = X[at + i]!;
	}
	// (Between his hips: some hang from there. Nothing made for any of it: gone
	// through for every frame of every man there is.)
	const mx = (OLD[18]! + OLD[21]!) / 2;
	const my = (OLD[19]! + OLD[22]!) / 2;
	const mz = (OLD[20]! + OLD[23]!) / 2;
	for (let i = 0; i < BONES.length; i++) {
		const bone = BONES[i]!;
		const a = bone[0] * 3;
		const b = bone[1] * 3;
		const mid = b < 0;
		const x = OLD[a]! - (mid ? mx : OLD[b]!);
		const y = OLD[a + 1]! - (mid ? my : OLD[b + 1]!);
		const z = OLD[a + 2]! - (mid ? mz : OLD[b + 2]!);
		const k = bone[2] / Math.max(1e-6, Math.sqrt(x * x + y * y + z * z));
		const o = at + a;
		const p = at + b;
		X[o] = (mid ? mx : X[p]!) + x * k;
		X[o + 1] = (mid ? my : X[p + 1]!) + y * k;
		X[o + 2] = (mid ? mz : X[p + 2]!) + z * k;
	}
};

// His foot put there (its ankle, toes and heel where they are in X): his knee over it,
// out the way it was, every bone as long as it is. Further off than his leg goes, all of
// the foot is that much nearer. (`s`: his right, 0, or his left.)
export const legTo = (X: Float64Array, at: number, s: 0 | 1): void => {
	const [hip, knee, ankle, ...rest] = SIDES[s];
	const h = at + hip * 3;
	const k = at + knee * 3;
	const a = at + ankle * 3;
	const [dx, dy, dz] = [
		X[a]! - X[h]!,
		X[a + 1]! - X[h + 1]!,
		X[a + 2]! - X[h + 2]!,
	];
	const far = Math.max(1e-6, Math.sqrt(dx * dx + dy * dy + dz * dz));
	const go = Math.max(1e-3, Math.min((THIGH + SHIN) * 0.998, far));
	const u = [dx / far, dy / far, dz / far] as const;
	const along = (THIGH * THIGH - SHIN * SHIN + go * go) / (2 * go);
	const out = Math.sqrt(Math.max(0, THIGH * THIGH - along * along));
	const p = [
		X[k]! - X[h]!,
		X[k + 1]! - X[h + 1]!,
		X[k + 2]! - X[h + 2]!,
	] as const;
	const on = p[0] * u[0] + p[1] * u[1] + p[2] * u[2];
	const q = [p[0] - on * u[0], p[1] - on * u[1], p[2] - on * u[2]] as const;
	const l = Math.max(1e-4, Math.sqrt(q[0] * q[0] + q[1] * q[1] + q[2] * q[2]));
	for (let c = 0; c < 3; c++) {
		X[k + c] = X[h + c]! + u[c]! * along + (q[c]! / l) * out;
		for (const r of [ankle, ...rest]) {
			X[at + r * 3 + c] = X[at + r * 3 + c]! - u[c]! * (far - go);
		}
	}
};

// THE FOOT HE TURNS ON: stood with the ball in both hands he may step with the one
// foot, not with both. From the first frame he is so (`on`), the foot that is down -
// of two, the one that would go the least - stays there till he no longer is; then
// over so many frames goes back to its own way. Gone further from it than his leg
// reaches, up on its toes, he has stepped: it lets go. `was`: which one it was as the
// frames before `past` ended, or -1. Which it is as the last of them ends.
const FREED = 4;
// A FOOT HE TURNS ROUND ON TURNS WITH HIM, on the ball of it, once his body is so far
// round from it: a hip goes no further, and his knee would bend backwards. (Radians;
// and how much quicker than he turns it may, a frame.)
const ROUND_ON = 0.75;
const ROUND_EASE = 0.05;
const wrapped = (x: number): number => Math.atan2(Math.sin(x), Math.cos(x));
const footAt = (
	X: Float64Array,
	t: number,
	pts: readonly number[],
): Float64Array => {
	const is = new Float64Array(9);
	for (const [i, p] of pts.entries()) {
		for (let c = 0; c < 3; c++) {
			is[i * 3 + c] = X[t * N3 + p * 3 + c]!;
		}
	}
	return is;
};
const turnedBy = (Q: Float64Array, f: number, by: number): void => {
	const [cos, sin] = [Math.cos(by), Math.sin(by)];
	for (const i of [f, f + 6]) {
		const x = Q[i]! - Q[f + 3]!;
		const y = Q[i + 1]! - Q[f + 4]!;
		Q[i] = Q[f + 3]! + x * cos - y * sin;
		Q[i + 1] = Q[f + 4]! + x * sin + y * cos;
	}
};
// (By how much it did, facing that way, `most` at the most.)
const turnedOn = (is: Float64Array, faces: number, most: number): number => {
	const off = wrapped(Math.atan2(is[4]! - is[7]!, is[3]! - is[6]!) - faces);
	const by = Math.min(most, Math.abs(off) - ROUND_ON);
	if (by <= 0) {
		return 0;
	}
	const goes = off > 0 ? -by : by;
	turnedBy(is, 0, goes);
	return goes;
};
const reaches = (is: Float64Array, X: Float64Array, h: number): boolean => {
	const full = (THIGH + SHIN) * 0.985;
	TOES.set(is);
	upOnToes(TOES, 0, X, h, full * full, 1);
	return (
		Math.sqrt(
			(X[h]! - TOES[0]!) ** 2 +
				(X[h + 1]! - TOES[1]!) ** 2 +
				(X[h + 2]! - TOES[2]!) ** 2,
		) <=
		full + STRETCH
	);
};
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
		let steps = false;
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
		const [hip, , ...pts] = SIDES[foot]!;
		// (As his foot is, and how his body would have it, a frame.)
		const is = footAt(X, t - 1, pts);
		const stood = is.slice();
		let own = footAt(X, t, pts);
		let face = facingOf(X, (t - 1) * N3);
		for (let k = t; k <= end; k++) {
			const faces = facingOf(X, k * N3);
			turnedOn(is, faces, Math.abs(wrapped(faces - face)) + ROUND_EASE);
			face = faces;
			if (!reaches(is, X, k * N3 + hip * 3)) {
				end = k - 1;
				steps = true;
				break;
			}
			own = footAt(X, k, pts);
			down[k * 2 + foot] = 1;
			for (const [i, p] of pts.entries()) {
				for (let c = 0; c < 3; c++) {
					X[k * N3 + p * 3 + c] = stood[i * 3 + c]!;
				}
			}
		}
		const by = pts.map((_, i) =>
			[0, 1, 2].map((c) => stood[i * 3 + c]! - own[i * 3 + c]!),
		);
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
		if (steps) {
			foot = -1;
		}
		t = Math.max(t, end);
	}
	return last > past && on(last - 1) ? foot : -1;
};

// NOBODY TURNS ROUND FASTER THAN A MAN CAN. Told to face the other way by half a second
// from now, and not of just when to turn, a network may do all of it from one frame to the
// next, his legs through each other. No faster than TURN degrees a second then: the rest of
// it as much before as after, all of him round his own hips. (His feet that are down come
// to rest after: see feetHeld.)
const TURN = 620;
export const turnsRound = (
	X: Float64Array,
	n: number,
	past: number,
	last: number,
	hz: number,
): void => {
	const most = (TURN * Math.PI) / 180 / hz;
	const from = Math.max(0, past - 1);
	const faces = new Float64Array(n);
	let quick = false;
	for (let t = from; t < last; t++) {
		const is = facingOf(X, t * N3);
		if (t === from) {
			faces[t] = is;
			continue;
		}
		const by = is - faces[t - 1]!;
		const goes = Math.atan2(Math.sin(by), Math.cos(by));
		quick ||= Math.abs(goes) > most;
		faces[t] = faces[t - 1]! + goes;
	}
	if (!quick) {
		return;
	}
	let was = faces[from]!;
	for (let t = past; t < last; t++) {
		let low = -Infinity;
		let high = Infinity;
		for (let k = from; k < last; k++) {
			const far = most * Math.abs(t - k);
			low = Math.max(low, faces[k]! - far);
			high = Math.min(high, faces[k]! + far);
		}
		const to = Math.max(was - most, Math.min(was + most, (low + high) / 2));
		was = to;
		const by = to - faces[t]!;
		if (Math.abs(by) < 1e-4) {
			continue;
		}
		const [c, s] = [Math.cos(by), Math.sin(by)];
		const at = t * N3;
		const x0 = (X[at + 18]! + X[at + 21]!) / 2;
		const y0 = (X[at + 19]! + X[at + 22]!) / 2;
		for (let p = at; p < at + N3; p += 3) {
			const x = X[p]! - x0;
			const y = X[p + 1]! - y0;
			X[p] = x0 + x * c - y * s;
			X[p + 1] = y0 + x * s + y * c;
		}
	}
};

// BACK IN THE GAME'S OWN MAN, he is on a foot that one has had down for a while: it came
// down so many frames before the first of his that is known, `last` (right, left). Shown
// only that one, a network has him come down just then, and he floats till it is there.
export type Lands = readonly [number, number];
const NO_LANDS: Lands = [0, 0];

// NOBODY GOES WITHOUT A STEP. Off a leap, a man on the go is never off the floor for
// longer than AIR of a second: he comes down on every step he takes. A network not sure
// that a foot is down says neither is, and he skims over the floor for a step or two. So
// with neither down for longer than that, the one most likely to be (`sure`), low over the
// floor and slower than he goes, is - and a frame on where it hardly moves.
const AIR = 0.14;
const ON_THE_GO = 3;
const LOW_BY = 0.35;
const SLOWER = 0.75;
// (The longer he would be off the floor without one, the less it has to look like a step:
// so much higher and faster over this many frames more. And the one he was on last, or is
// on next, so near, is the less likely: he would hop.)
const LESS_LIKE = [0.3, 0.3, 5] as const;
const HOPS = [0.6, 5] as const;
export const comesDown = (
	X: Float64Array,
	down: Uint8Array,
	n: number,
	past: number,
	last: number,
	hz: number,
	pace: (t: number) => number,
	up: (t: number) => boolean,
	sure: (t: number, s: number) => number,
	lands: Lands = NO_LANDS,
): void => {
	const goes = (t: number, s: number) => {
		const a = SIDES[s]![2] * 3;
		const [i, j] = [t - 1, t + 1];
		const x = X[j * N3 + a]! - X[i * N3 + a]!;
		const y = X[j * N3 + a + 1]! - X[i * N3 + a + 1]!;
		return (Math.sqrt(x * x + y * y) / 2) * hz;
	};
	const stands = (t: number, s: number, more: number) =>
		t >= past &&
		t < last &&
		t + 1 < n &&
		X[t * N3 + SIDES[s]![3] * 3 + 2]! < LOW_BY + LESS_LIKE[0] * more &&
		goes(t, s) < (SLOWER + LESS_LIKE[1] * more) * pace(t);
	const hops = (t: number, s: number) => {
		for (let g = 1; g <= HOPS[1]; g++) {
			const own =
				(t >= g && down[(t - g) * 2 + s]) ||
				(t + g < n && down[(t + g) * 2 + s]);
			const other =
				(t >= g && down[(t - g) * 2 + 1 - s]) ||
				(t + g < n && down[(t + g) * 2 + 1 - s]);
			if (own || other) {
				return own && !other ? HOPS[0] : 0;
			}
		}
		return 0;
	};
	const most = Math.round(AIR * hz);
	for (let t = past; t < last; t++) {
		if (down[t * 2] || down[t * 2 + 1]) {
			continue;
		}
		let from = t;
		while (from > 0 && !down[(from - 1) * 2] && !down[from * 2 - 1]) {
			from--;
		}
		let to = t;
		while (
			to + 1 < n &&
			!down[(to + 1) * 2] &&
			!down[(to + 1) * 2 + 1] &&
			to + 1 < last - Math.max(lands[0], lands[1])
		) {
			to++;
		}
		if (to - from + 1 <= most) {
			t = to;
			continue;
		}
		const more = Math.min(1, (to - from - most) / LESS_LIKE[2]);
		let best = -Infinity;
		let at = -1;
		let foot = 0;
		for (let k = Math.max(past, from + 1); k < Math.min(last, to); k++) {
			if (pace(k) < ON_THE_GO || up(k)) {
				continue;
			}
			for (const s of [0, 1]) {
				const q = sure(k, s) - hops(k, s);
				if (q > best && stands(k, s, more)) {
					best = q;
					at = k;
					foot = s;
				}
			}
		}
		if (at < 0) {
			t = to;
			continue;
		}
		down[at * 2 + foot] = 1;
		const other = sure(at - 1, foot) > sure(at + 1, foot) ? at - 1 : at + 1;
		if (other > from && other < to && stands(other, foot, more)) {
			down[other * 2 + foot] = 1;
		}
		// (Again from where he was off it: what is left of it either side.)
		t = Math.max(past, from) - 1;
	}
};

// HIS STEPS ARE AS QUICK AS REAL MEN'S. NBA men off film take .13 s over a step of half
// a foot, .2 over one of a foot and a quarter, .3 over two and a third, .43 over four -
// quicker the faster they go - and stand on it the rest of the time. A network sure of
// where his feet go and not of just when has them on their way half as long again: he
// glides. So a foot longer on its way than that leaves the floor later, or is down
// sooner - whichever his leg reaches better - and goes the same way, as high, in between.
const STEP = 0.17;
const STEP_FAR = 0.67;
const STEP_PACE = 0.035;
const STEP_LEAST = 0.68;
const stepTime = (far: number, pace: number): number =>
	STEP *
	Math.exp(STEP_FAR * Math.log(Math.max(0.05, far))) *
	Math.max(STEP_LEAST, 1 - STEP_PACE * Math.max(0, pace - 2));
// (Some are quicker than others: so much of what one is longer than that stays - and all
// of it at a run, from the one pace to the other, ft/s: his stride says when, there.)
const STEP_OWN = 0.3;
const STEP_RUNS = [7, 11] as const;
// (A foot put down again within this of where it stood, feet, and turned no more than
// that, had no step to take: it stays, till it has.)
const NO_STEP = 0.3;
const NO_TURN = 0.94;
// (No quicker over what is left of it than so many times as fast as a real one goes all of
// it, or as he goes himself.)
const DARTS = [1.5, 2.3] as const;
// (How far past what his leg reaches it may stand on, feet.)
const STRETCH = 0.03;
// HE GOES FASTER BY PUSHING. Speeding up, real men stay on a foot till it is this much of a
// leg behind them, over on its toes, the leg all but straight (film and markers: 44 to 61
// hundredths, the knee at 150 to 167 degrees). Not sure of just when, a network lets go of
// it a frame or two before: he is pulled along. So he stays on it that much longer, as far
// as his leg goes, and swings it through in what is left. (From so hard on, ft/s2, and all
// of it from there; no more frames than that, and so many left to swing it in.)
const PUSH_BEHIND = 0.56;
const PUSH_HARD = [2, 5] as const;
const PUSH_MOST = 3;
const PUSH_SWING = 4;
const TOES = new Float64Array(9);
const PUSHED = new Float64Array(9);
export const quickSteps = (
	X: Float64Array,
	down: Uint8Array,
	n: number,
	past: number,
	last: number,
	hz: number,
	// (Feet his body's hips go a second, at a frame.)
	pace: (t: number) => number,
	// (Up in a leap of his then: down again when the floor is there.)
	up: (t: number) => boolean,
	lands: Lands = NO_LANDS,
): void => {
	const reach = (THIGH + SHIN) * 0.985;
	// (The foot `at` he let go of at `b`, down again at `c`: so many frames longer he stays
	// on it. How it stands as he leaves it: PUSHED.)
	const pushes = (
		s: number,
		b: number,
		c: number,
		hip: number,
		at: (t: number, i: number) => number,
	): number => {
		const [i, j] = [Math.max(0, b - 2), Math.min(n - 1, b + 2)];
		const gains = ((pace(j) - pace(i)) / (j - i)) * hz;
		const hard = Math.min(
			1,
			(gains - PUSH_HARD[0]) / (PUSH_HARD[1] - PUSH_HARD[0]),
		);
		if (b < past - 1 || b < 1 || hard <= 0) {
			return 0;
		}
		const h = (t: number, k: number) => X[t * N3 + hip * 3 + k]!;
		const x = h(b + 1, 0) - h(b - 1, 0);
		const y = h(b + 1, 1) - h(b - 1, 1);
		const goes = Math.max(1e-6, Math.sqrt(x * x + y * y));
		const till = PUSH_BEHIND * (0.5 + 0.5 * hard) * (THIGH + SHIN);
		let e = 0;
		while (
			e < PUSH_MOST &&
			c - b - e - 2 >= PUSH_SWING &&
			b + e + 1 < last &&
			// (Not on once he stands on the other: a frame of both, as real men.)
			!(e > 0 && down[(b + e) * 2 + 1 - s] && down[(b + e - 1) * 2 + 1 - s]) &&
			((h(b + e, 0) - at(b, 0)) * x + (h(b + e, 1) - at(b, 1)) * y) / goes <
				till - 0.1
		) {
			for (let i = 0; i < 9; i++) {
				TOES[i] = at(b, i);
			}
			const H = (b + e + 1) * N3 + hip * 3;
			upOnToes(TOES, 0, X, H, reach * reach, 1);
			const [dx, dy, dz] = [0, 1, 2].map((k) => X[H + k]! - TOES[k]!);
			if (Math.sqrt(dx! * dx! + dy! * dy! + dz! * dz!) - reach > STRETCH) {
				break;
			}
			PUSHED.set(TOES);
			e++;
		}
		return e;
	};
	for (const [s, [hip, , ank, toe, heel]] of SIDES.entries()) {
		const pts = [ank, toe, heel];
		const at = (t: number, i: number) =>
			X[t * N3 + pts[(i / 3) | 0]! * 3 + (i % 3)]!;
		const mid = (t: number, c: number) =>
			(at(t, c) + at(t, 3 + c) + at(t, 6 + c)) / 3;
		// (So far past his reach, stood at `from` as he is at `t`.)
		const past3 = (t: number, from: number) => {
			const h = t * N3 + hip * 3;
			const x = X[h]! - at(from, 0);
			const y = X[h + 1]! - at(from, 1);
			const z = X[h + 2]! - at(from, 2);
			return Math.sqrt(x * x + y * y + z * z) - reach;
		};
		let b = -1;
		for (let t = 0; t < n; t++) {
			if (!down[t * 2 + s]) {
				continue;
			}
			if (b < 0 || t - b < 2 || t <= past) {
				b = t;
				continue;
			}
			// On its way from `b` to `c`.
			const c = t;
			const dx = mid(c, 0) - mid(b, 0);
			const dy = mid(c, 1) - mid(b, 1);
			const far = Math.sqrt(dx * dx + dy * dy);
			const tx = at(b, 3) - at(b, 6);
			const ty = at(b, 4) - at(b, 7);
			const ux = at(c, 3) - at(c, 6);
			const uy = at(c, 4) - at(c, 7);
			const turned =
				(tx * ux + ty * uy) /
				Math.max(1e-6, Math.sqrt((tx * tx + ty * ty) * (ux * ux + uy * uy)));
			let end = c;
			while (end + 1 < n && down[(end + 1) * 2 + s]) {
				end++;
			}
			if (
				far < NO_STEP &&
				turned > NO_TURN &&
				b >= past - 1 &&
				end < last &&
				past3(end, b) < STRETCH
			) {
				// (On from there he goes to the next one, or to the end of the window.)
				let next = end + 1;
				while (next < last && !down[next * 2 + s]) {
					next++;
				}
				const by = new Float64Array(9);
				for (let i = 0; i < 9; i++) {
					by[i] = at(b, i) - at(end, i);
				}
				for (let k = b + 1; k < next; k++) {
					const u = k <= end ? 0 : (k - end) / (next - end);
					const w = 1 - u * u * (3 - 2 * u);
					for (let i = 0; i < 9; i++) {
						const q = k * N3 + pts[(i / 3) | 0]! * 3 + (i % 3);
						X[q] = k <= end ? at(b, i) : X[q]! + by[i]! * w;
					}
					if (k <= end) {
						down[k * 2 + s] = 1;
					}
				}
				b = end;
				t = end;
				continue;
			}
			const m = (b + c) >> 1;
			if (up(m) || up(b + 1) || up(c - 1)) {
				b = c;
				continue;
			}
			const v = pace(m);
			const [walks, runs] = STEP_RUNS;
			const much =
				(1 - STEP_OWN) * Math.max(0, Math.min(1, (runs - v) / (runs - walks)));
			const is = c - b - 2 * STAYS;
			const darts = Math.max((DARTS[0] * far) / stepTime(far, v), DARTS[1] * v);
			const push = pushes(s, b, c, hip, at);
			let less = Math.round((is - stepTime(far, v) * hz) * much);
			// (Two frames of it off the floor, at the least.)
			less = Math.max(push, Math.min(less, c - b - 3));
			// (So much sooner at the least: as far as his leg goes, see Lands.)
			let soon = c === last ? Math.min(lands[s]!, c - b - 3 - push) : 0;
			const own = less;
			less = Math.max(less, push + soon);
			if (less > 0) {
				let best = Infinity;
				let off = 0;
				let on = 0;
				for (; less > 0 && less >= push && best === Infinity; less--) {
					if (less < push + soon) {
						soon--;
						less = Math.max(own, push + soon);
					}
					for (let e = push; e <= less - soon; e++) {
						const l = less - e;
						// (What he has done already he has done.)
						if ((e > 0 && b < past - 1) || c - l < past || c > last) {
							continue;
						}
						// (Nor does it dart there from where it is by then.)
						const f = Math.max(b + e, past - 1);
						const gx = mid(c, 0) - mid(f, 0);
						const gy = mid(c, 1) - mid(f, 1);
						if (
							(e > push || l > 0) &&
							Math.sqrt(gx * gx + gy * gy) * hz > darts * (c - l - f - STAYS)
						) {
							continue;
						}
						let cost = 0.02 * Math.abs(e - l);
						let far = -Infinity;
						for (let k = push + 1; k <= e; k++) {
							const o = past3(b + k, b);
							far = Math.max(far, o);
							cost += Math.max(0, o + 0.3) ** 2;
						}
						for (let k = 1; k <= l; k++) {
							const o = past3(c - k, c);
							far = Math.max(far, o);
							cost += Math.max(0, o + 0.3) ** 2;
						}
						if (far < STRETCH && cost < best) {
							best = cost;
							off = e;
							on = l;
						}
					}
				}
				if (best < Infinity) {
					const from = Math.max(b, past - 1);
					const b1 = Math.max(b + off, past - 1);
					const c1 = c - on;
					const was = new Float64Array((c - from + 1) * 9);
					for (let k = from; k <= c; k++) {
						for (let i = 0; i < 9; i++) {
							was[(k - from) * 9 + i] = at(k, i);
						}
					}
					for (let k = Math.max(past, b + 1); k < c; k++) {
						const f =
							k <= b1
								? 0
								: k >= c1
									? c - from
									: ((k - b1) / (c1 - b1)) * (c - from);
						const j = Math.min(c - from - 1, Math.floor(f));
						for (let i = 0; i < 9; i++) {
							const v = was[j * 9 + i]!;
							X[k * N3 + pts[(i / 3) | 0]! * 3 + (i % 3)] =
								v + (was[(j + 1) * 9 + i]! - v) * (f - j);
						}
						down[k * 2 + s] = (k <= b1 && b >= past - 1) || k >= c1 ? 1 : 0;
						// (Over on his toes at the last of it, and on from there.)
						if (push > 0 && off === push && k >= b1) {
							const u = Math.min(1, (k - b1) / Math.max(1, c1 - b1));
							const w = 1 - u * u * (3 - 2 * u);
							for (let i = 0; i < 9; i++) {
								X[k * N3 + pts[(i / 3) | 0]! * 3 + (i % 3)] =
									X[k * N3 + pts[(i / 3) | 0]! * 3 + (i % 3)]! +
									(PUSHED[i]! - was[i]!) * w;
							}
						}
					}
				}
			}
			b = c;
		}
	}
};

// EACH FOOT COMES DOWN ON ITS OWN SIDE. Going sideways, or turning, a network not sure which
// foot goes next puts the one down across the other beside it, his shins through each
// other: nobody can stand so. One well ahead of the other or behind it is a crossover, and
// is let be; beside it, it comes down as far over to its own side as that takes (his hips'
// way), up to SIDE_MOST of a foot, and goes there and on from there by as much.
const SIDE_LEAST = 0.3;
const SIDE_MOST = 0.9;
const BESIDE = [0.6, 1.1] as const;
export const ownSide = (
	X: Float64Array,
	down: Uint8Array,
	n: number,
	past: number,
	last: number,
): void => {
	const at = (t: number, p: number, c: number) => X[t * N3 + p * 3 + c]!;
	for (const [s, [hip, , ank, toe, heel]] of SIDES.entries()) {
		const [hip2, , ank2, toe2] = SIDES[1 - s]!;
		const by = new Float64Array(n * 2);
		let any = false;
		const midOf = (t: number, a: number, b: number, c: number) =>
			(at(t, a, c) + at(t, b, c)) / 2;
		for (let c = past; c < last; c++) {
			if (!down[c * 2 + s]) {
				continue;
			}
			let end = c;
			while (end + 1 < last && down[(end + 1) * 2 + s]) {
				end++;
			}
			if (down[(c - 1) * 2 + s]) {
				c = end;
				continue;
			}
			let most = 0;
			let wx = 0;
			let wy = 0;
			for (let t = c; t <= end; t++) {
				const x = at(t, hip, 0) - at(t, hip2, 0);
				const y = at(t, hip, 1) - at(t, hip2, 1);
				const l = Math.max(1e-3, Math.sqrt(x * x + y * y));
				const dx = midOf(t, ank, toe, 0) - midOf(t, ank2, toe2, 0);
				const dy = midOf(t, ank, toe, 1) - midOf(t, ank2, toe2, 1);
				const out = (dx * x + dy * y) / l;
				const on = Math.abs(dx * y - dy * x) / l;
				const beside = Math.max(
					0,
					Math.min(1, (BESIDE[1] - on) / (BESIDE[1] - BESIDE[0])),
				);
				const asks =
					Math.min(SIDE_MOST, SIDE_LEAST - out) *
					beside *
					(down[t * 2 + 1 - s] ? 1 : 0.6);
				if (asks > most) {
					most = asks;
					wx = x / l;
					wy = y / l;
				}
			}
			if (most > 0) {
				any = true;
				let b = c - 1;
				while (b > past - 1 && !down[b * 2 + s]) {
					b--;
				}
				let d = end + 1;
				while (d < last && !down[d * 2 + s]) {
					d++;
				}
				for (let t = b + 1; t < d; t++) {
					const u =
						t < c ? (t - b) / (c - b) : t <= end ? 1 : (d - t) / (d - end);
					const w = u * u * (3 - 2 * u) * most;
					by[t * 2] = by[t * 2]! + wx * w;
					by[t * 2 + 1] = by[t * 2 + 1]! + wy * w;
				}
			}
			c = end;
		}
		if (!any) {
			continue;
		}
		for (let t = past; t < last; t++) {
			for (const p of [ank, toe, heel]) {
				X[t * N3 + p * 3] = X[t * N3 + p * 3]! + by[t * 2]!;
				X[t * N3 + p * 3 + 1] = X[t * N3 + p * 3 + 1]! + by[t * 2 + 1]!;
			}
		}
	}
};

// A FOOT GOES ROUND THE OTHER LEG on its way, not through it: nearest that shin at its own
// height, nowhere closer than ROUND_BY (feet, from the middle of one to the middle of the
// other), and the way it is off it already - the one way all of that step, more and more
// till it is by and less and less till it is down again where it was to be.
const ROUND_BY = 0.34;
export const goesRound = (
	X: Float64Array,
	down: Uint8Array,
	n: number,
	past: number,
	last: number,
): void => {
	for (const [s, [, , ank, toe, heel]] of SIDES.entries()) {
		const [, knee, other] = SIDES[1 - s]!;
		// (Off the other shin, over the floor.)
		const off = (t: number, c: number): number => {
			const at = t * N3;
			const low = X[at + other * 3 + 2]!;
			const up = Math.max(
				0,
				Math.min(
					1,
					(X[at + ank * 3 + 2]! - low) /
						Math.max(0.3, X[at + knee * 3 + 2]! - low),
				),
			);
			const o = X[at + other * 3 + c]!;
			return X[at + ank * 3 + c]! - o - (X[at + knee * 3 + c]! - o) * up;
		};
		for (let b = past - 1; b < last - 1; b++) {
			if (down[(b + 1) * 2 + s]) {
				continue;
			}
			let c = b + 1;
			while (c < last && c < n - 1 && !down[c * 2 + s]) {
				c++;
			}
			for (let go = 0; go < 2; go++) {
				let near = ROUND_BY * ROUND_BY;
				let at = -1;
				let wx = 0;
				let wy = 0;
				for (let t = b; t < c; t++) {
					const [x, y] = [off(t, 0), off(t, 1)];
					const [ex, ey] = [off(t + 1, 0) - x, off(t + 1, 1) - y];
					const long = Math.max(1e-6, ex * ex + ey * ey);
					const u = Math.max(0, Math.min(1, -(x * ex + y * ey) / long));
					const [px, py] = [x + ex * u, y + ey * u];
					const d = px * px + py * py;
					if (d < near && t + u > b + 0.2 && t + u < c - 0.2) {
						near = d;
						at = t + u;
						// (Straight through the middle of it: square to the way it goes.)
						const l = Math.sqrt(d);
						const g = Math.sqrt(long);
						wx = l > 1e-3 ? px / l : -ey / g;
						wy = l > 1e-3 ? py / l : ex / g;
					}
				}
				if (at < 0) {
					break;
				}
				const much = (t: number) => {
					const u = t < at ? (t - b) / (at - b) : (c - t) / (c - at);
					return u * u * (3 - 2 * u);
				};
				const t0 = Math.floor(at);
				const there = much(t0) * (1 - at + t0) + much(t0 + 1) * (at - t0);
				const by = Math.min(
					ROUND_BY,
					(ROUND_BY - Math.sqrt(near)) / Math.max(0.3, there),
				);
				for (let t = b + 1; t < c; t++) {
					const w = by * much(t);
					for (const p of [ank, toe, heel]) {
						X[t * N3 + p * 3] = X[t * N3 + p * 3]! + wx * w;
						X[t * N3 + p * 3 + 1] = X[t * N3 + p * 3 + 1]! + wy * w;
					}
				}
			}
			b = c - 1;
		}
	}
};

// AN ARM GOES ROUND HIM, not through him. Men with markers on them never have a forearm
// nearer the middle of themselves than ROUND_HIM (feet, from the line between his hips and
// his neck): on its way from behind him to ahead, or with one real man's arms giving over
// to the next's, his went straight through. That near, it is out where it is already, and
// the more on its own side the nearer it was to right through the middle. His arm as long
// as it is, and his fingers with it.
const ROUND_HIM = 0.4;
const TRUNK = new Float64Array(6);
const FROM_HIM = new Float64Array(7);
// (Where his forearm - its elbow at e, its wrist at w - and TRUNK, its foot and the way up
// it, are nearest: how far apart; and the point of that on the trunk, the way off it, how
// far down the forearm.)
const nearHim = (X: Float64Array, e: number, w: number): number => {
	const u = TRUNK;
	let [dd, du, dr, ur, uu] = [0, 0, 0, 0, 0];
	for (let c = 0; c < 3; c++) {
		const d = X[w + c]! - X[e + c]!;
		const r = X[e + c]! - u[c]!;
		const v = u[3 + c]!;
		dd += d * d;
		du += d * v;
		dr += d * r;
		ur += v * r;
		uu += v * v;
	}
	const den = dd * uu - du * du;
	const first =
		den > 1e-9 ? Math.max(0, Math.min(1, (du * ur - dr * uu) / den)) : 0;
	const h = Math.max(0, Math.min(1, (du * first + ur) / Math.max(1e-6, uu)));
	const b = Math.max(0, Math.min(1, (du * h - dr) / Math.max(1e-9, dd)));
	let near = 0;
	for (let c = 0; c < 3; c++) {
		const at = u[c]! + u[3 + c]! * h;
		const off = X[e + c]! + (X[w + c]! - X[e + c]!) * b - at;
		FROM_HIM[c] = at;
		FROM_HIM[3 + c] = off;
		near += off * off;
	}
	FROM_HIM[6] = b;
	return Math.sqrt(near);
};
const apart = (X: Float64Array, p: number, q: number): number =>
	Math.sqrt(
		(X[p]! - X[q]!) ** 2 +
			(X[p + 1]! - X[q + 1]!) ** 2 +
			(X[p + 2]! - X[q + 2]!) ** 2,
	);
// (The point at p as far from the one at q as it is to be, the way it is.)
const setApart = (X: Float64Array, p: number, q: number, l: number): void => {
	const k = l / Math.max(1e-6, apart(X, p, q));
	for (let c = 0; c < 3; c++) {
		X[p + c] = X[q + c]! + (X[p + c]! - X[q + c]!) * k;
	}
};

// AN ELBOW BENDS 145 DEGREES and no more: a forearm further round than that off his
// upper arm is put back to it, slowing down over the last of it, his fingers with it.
const BENDS = (145 * Math.PI) / 180;
const SLOWS = (15 * Math.PI) / 180;
// (The cosine of where it begins to.)
const SLOWS_FROM = -0.6428;
const UPPER = new Float64Array(3);
const FORE = new Float64Array(3);
const bentNoFurther = (
	X: Float64Array,
	a: number,
	e: number,
	w: number,
	g: number,
): void => {
	const upper = Math.max(1e-6, apart(X, e, a));
	const fore = Math.max(1e-6, apart(X, w, e));
	let c = 0;
	for (let k = 0; k < 3; k++) {
		UPPER[k] = (X[e + k]! - X[a + k]!) / upper;
		FORE[k] = (X[w + k]! - X[e + k]!) / fore;
		c += UPPER[k]! * FORE[k]!;
	}
	const off = Math.sqrt(Math.max(0, 1 - c * c));
	if (c > SLOWS_FROM || off < 1e-4) {
		return;
	}
	const over = Math.acos(Math.max(-1, c)) - (BENDS - SLOWS);
	const bent = BENDS - SLOWS + SLOWS * Math.tanh(over / SLOWS);
	const out = Math.sin(bent) / off;
	const on = Math.cos(bent) - out * c;
	for (let k = 0; k < 3; k++) {
		const by = (on * UPPER[k]! + (out - 1) * FORE[k]!) * fore;
		X[w + k] = X[w + k]! + by;
		X[g + k] = X[g + k]! + by;
	}
};
// So far a frame (`goes`), none of them more than `most` has it: what is too much goes to
// the others, as much as each has room for.
const spread = (goes: number[], most: (i: number) => number): number[] => {
	const is = goes.slice();
	for (let k = 0; k < goes.length; k++) {
		let over = 0;
		let room = 0;
		for (const [i, l] of is.entries()) {
			over += Math.max(0, l - most(i));
			room += Math.max(0, most(i) - l);
		}
		if (over < 1e-3) {
			break;
		}
		for (const [i, l] of is.entries()) {
			is[i] =
				l > most(i)
					? most(i)
					: l + ((most(i) - l) * over) / Math.max(over, room);
		}
	}
	return is;
};
// (Where each of those frames is then, on the way as it was: in frames of that.)
const alongIt = (goes: number[], is: number[]): number[] => {
	let to = 0;
	let k = 0;
	let gone = 0;
	return is.map((l) => {
		to += l;
		while (k < goes.length - 1 && gone + goes[k]! < to) {
			gone += goes[k]!;
			k++;
		}
		return k + Math.max(0, Math.min(1, (to - gone) / Math.max(1e-6, goes[k]!)));
	});
};

// AN ARM IS NO QUICKER THAN ONE. Done with what had them up there, a network has his
// hands from over his head to his chest in one frame, three feet in a fifteenth of a second:
// real men let them down over a quarter of one. So where a hand goes further than
// ARM_GOES from his shoulder in a frame, the frames round it take their share of it -
// not where it is at a ball (`busy`), that is as quick as it has to be.
const ARM_GOES = 1.3;
const ARM_ROUND = 3;
export const armsQuick = (
	X: Float64Array,
	past: number,
	last: number,
	busy: (t: number) => boolean,
): void => {
	for (let s = 0; s < 2; s++) {
		const pts = [6 + s * 3, 12 + s * 3, 54 + s * 3];
		const from = (t: number, p: number, c: number) =>
			X[t * N3 + p + c]! - X[t * N3 + s * 3 + c]!;
		const gone = (t: number) =>
			Math.hypot(
				...[0, 1, 2].map((c) => from(t, pts[1]!, c) - from(t - 1, pts[1]!, c)),
			);
		for (let t = past; t < last; t++) {
			if (gone(t) <= ARM_GOES || busy(t) || busy(t - 1)) {
				continue;
			}
			let b = t - 1;
			while (b >= past && b > t - 1 - ARM_ROUND && !busy(b - 1)) {
				b--;
			}
			let c = t;
			while (c < last - 1 && c < t + ARM_ROUND && !busy(c + 1)) {
				c++;
			}
			const goes: number[] = [];
			for (let k = b + 1; k <= c; k++) {
				goes.push(gone(k));
			}
			const far = goes.reduce((sum, l) => sum + l, 0);
			const most = Math.max(ARM_GOES, (1.5 * far) / goes.length);
			const along = alongIt(
				goes,
				spread(goes, () => most),
			);
			const was = new Float64Array((c - b + 1) * 9);
			for (let k = b; k <= c; k++) {
				for (let i = 0; i < 9; i++) {
					was[(k - b) * 9 + i] = from(k, pts[(i / 3) | 0]!, i % 3);
				}
			}
			for (let k = b + 1; k < c; k++) {
				const at = k * N3 + s * 3;
				const [e, w] = [k * N3 + pts[0]!, k * N3 + pts[1]!];
				const [upper, fore] = [apart(X, e, at), apart(X, w, e)];
				const j = Math.min(c - b - 1, Math.floor(along[k - b - 1]!));
				const u = along[k - b - 1]! - j;
				for (let i = 0; i < 9; i++) {
					const v = was[j * 9 + i]!;
					X[k * N3 + pts[(i / 3) | 0]! + (i % 3)] =
						X[at + (i % 3)]! + v + (was[(j + 1) * 9 + i]! - v) * u;
				}
				const hand = [0, 1, 2].map((q) => X[w + q]!);
				setApart(X, e, at, upper);
				setApart(X, w, e, fore);
				for (let q = 0; q < 3; q++) {
					const g = k * N3 + pts[2]! + q;
					X[g] = X[g]! + X[w + q]! - hand[q]!;
				}
			}
			t = c;
		}
	}
};
export const armsRound = (
	X: Float64Array,
	past: number,
	last: number,
): void => {
	const u = TRUNK;
	const from = FROM_HIM;
	for (let t = past; t < last; t++) {
		const f = t * N3;
		for (let c = 0; c < 3; c++) {
			u[c] = (X[f + 18 + c]! + X[f + 21 + c]!) / 2;
			u[3 + c] = X[f + 48 + c]! - u[c]!;
		}
		for (let s = 0; s < 2; s++) {
			const [a, o] = [f + s * 3, f + (1 - s) * 3];
			const [e, w, g] = [a + 6, a + 12, a + 54];
			for (let go = 0; go < 4; go++) {
				const near = nearHim(X, e, w);
				if (near >= ROUND_HIM - 1e-3) {
					break;
				}
				// (Out to his own side, square to his trunk.)
				const side = [0, 1, 2].map((c) => X[a + c]! - X[o + c]!);
				const uu = Math.max(1e-6, u[3]! ** 2 + u[4]! ** 2 + u[5]! ** 2);
				const on =
					(side[0]! * u[3]! + side[1]! * u[4]! + side[2]! * u[5]!) / uu;
				const flat = side.map((x, c) => x - u[3 + c]! * on);
				const wide = Math.max(1e-3, Math.hypot(...flat));
				const own = 1 - near / ROUND_HIM;
				const way = flat.map(
					(x, c) => from[3 + c]! / ROUND_HIM + (x / wide) * own,
				);
				const much = ROUND_HIM / Math.max(1e-3, Math.hypot(...way));
				const b = from[6]!;
				const share = b * b + (1 - b) * (1 - b);
				const [upper, fore] = [apart(X, e, a), apart(X, w, e)];
				const was = [X[w]!, X[w + 1]!, X[w + 2]!];
				for (let c = 0; c < 3; c++) {
					const by = (way[c]! * much - from[3 + c]!) / share;
					X[e + c] = X[e + c]! + by * (1 - b);
					X[w + c] = X[w + c]! + by * b;
				}
				setApart(X, e, a, upper);
				setApart(X, w, e, fore);
				for (let c = 0; c < 3; c++) {
					X[g + c] = X[g + c]! + X[w + c]! - was[c]!;
				}
			}
			bentNoFurther(X, a, e, w, g);
		}
	}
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
export const SIDES = [
	[7, 9, 11, 13, 15],
	[6, 8, 10, 12, 14],
] as const;
const middle = (v: number[]): number => {
	v.sort((a, b) => a - b);
	const n = v.length;
	return n % 2 ? v[(n - 1) / 2]! : (v[n / 2 - 1]! + v[n / 2]!) / 2;
};
// HIS HEEL COMES UP as he goes on over his foot: down flat, he stands so till the last
// frames of it, and then he is over on the ball of it as far as he goes - his toes where
// they are. (Held all of one piece at the middle of all that, he ran up on his toes, his
// knee bent for it.)
const ROLLS = 3;
// (How far his ankle is up over his toes for each foot of it, flat on the floor.)
const FLAT = 0.332;
const slopeOf = (Q: ArrayLike<number>, f: number): number => {
	const x = Q[f]! - Q[f + 3]!;
	const y = Q[f + 1]! - Q[f + 4]!;
	const z = Q[f + 2]! - Q[f + 5]!;
	return z / Math.max(1e-6, Math.sqrt(x * x + y * y + z * z));
};
// (The foot at `f` - ankle, toes, heel - over about its toes till it slopes so.)
const rolled = (Q: Float64Array, f: number, slope: number): void => {
	const x = Q[f]! - Q[f + 3]!;
	const y = Q[f + 1]! - Q[f + 4]!;
	const flat = Math.sqrt(x * x + y * y);
	const is = slopeOf(Q, f);
	const to = Math.min(0.97, slope);
	if (flat < 0.05 || Math.abs(to - is) < 1e-6) {
		return;
	}
	const [c0, c1] = [Math.sqrt(1 - is * is), Math.sqrt(1 - to * to)];
	const cos = c0 * c1 + is * to;
	const sin = to * c0 - is * c1;
	for (const p of [0, 6]) {
		const back =
			((Q[f + p]! - Q[f + 3]!) * x + (Q[f + p + 1]! - Q[f + 4]!) * y) / flat;
		const up = Q[f + p + 2]! - Q[f + 5]!;
		const by = back * cos - up * sin - back;
		Q[f + p] = Q[f + p]! + (x / flat) * by;
		Q[f + p + 1] = Q[f + p + 1]! + (y / flat) * by;
		Q[f + p + 2] = Q[f + 5]! + back * sin + up * cos;
	}
};
// (That foot over on its toes, as far as men are as they leave the floor at the most and
// `much` of it, till the hip at `h` is no further from its ankle than `full`, squared.
// Only one he has gone on past, the way it points.)
const TOES_MOST = 0.8;
const PAST_IT = 0.3;
const upOnToes = (
	Q: Float64Array,
	f: number,
	X: Float64Array,
	h: number,
	full: number,
	much: number,
): void => {
	const far = () =>
		(X[h]! - Q[f]!) ** 2 +
		(X[h + 1]! - Q[f + 1]!) ** 2 +
		(X[h + 2]! - Q[f + 2]!) ** 2;
	if (far() <= full) {
		return;
	}
	const x = Q[f + 3]! - Q[f]!;
	const y = Q[f + 4]! - Q[f + 1]!;
	const past =
		((X[h]! - Q[f]!) * x + (X[h + 1]! - Q[f + 1]!) * y) /
		Math.max(0.05, Math.sqrt(x * x + y * y));
	if (past <= 0) {
		return;
	}
	const is = slopeOf(Q, f);
	const most = is + (TOES_MOST - is) * Math.min(1, past / PAST_IT) * much;
	for (let to = is + 0.04; to < most + 0.04 && far() > full; to += 0.04) {
		rolled(Q, f, Math.min(to, most));
	}
};
const eased = (gap: number): number =>
	gap >= EASE ? 0 : (1 - gap / EASE) ** 2 * (1 + (2 * gap) / EASE);
// A FOOT ON ITS WAY IS OFF THE FLOOR, his heel up: at 3 ft/s real men's (film,
// markers) goes about an inch over it with his heel at 2, at 12 an inch and a
// half with his heel at 5. One flat on the floor and going is a man on skates.
// `goes`, ft a frame. (Turned up about his toes; toes up instead, his heel may
// be down.) `till`: how many frames till he comes down on it. His heel is up behind
// him, and comes down again as his foot reaches out ahead: all but flat a frame before
// it lands, and near the floor for two before that (film and markers, 7 to 24 ft/s).
// (Held up till it landed, his shin hung back under a bent knee.)
const LOW = 0.05;
const COMES_DOWN = 4;
export const clearOf = (
	Q: Float64Array,
	at: number,
	goes: number,
	till = COMES_DOWN,
): void => {
	const up = Math.max(0, Math.min(1, (till - 1) / (COMES_DOWN - 1)));
	const low = LOW + Math.min(0.15, 0.13 * goes) * Math.min(1, 0.35 + up);
	const high = low + Math.min(0.3, 0.75 * goes) * up * up;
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

// HOW HIGH HIS SOLE IS BY HOW FAR HE IS FROM WHERE HE STANDS (men with markers, 5 to 20
// ft/s): a foot comes down onto its spot out of the air, near two inches up till half a
// foot short of it, and leaves it the sooner the faster he goes: at a sprint it is five up
// by half a foot and eight by one. Lowered by time instead, his sole skimmed in an inch
// off the floor for the last foot of it, which is a foot that slides. `gone` and `left`,
// ft from the spot it was on and to the one it comes down on; `pace` ft/s, `ahead` 1 for
// one who goes the way he faces to 0 for one who slides or backs up. Of the middle man's,
// as much as nearly all of them have.
const HIGH_OF = 0.95;
const LANDS_IN = 0.22;
const LEAVES_IN = 0.5;
// (And of what one at a run does, a man at a walk does as much: a step of a foot goes an
// inch up half way, one of two and a half an inch and a half. Any less and it is dragged.)
const WALKS = 0.6;
const soleHigh = (
	gone: number,
	left: number,
	pace: number,
	ahead: number,
): number => {
	const goes = WALKS + (1 - WALKS) * Math.max(0, Math.min(1, (pace - 2) / 6.5));
	const fast = Math.max(0, Math.min(pace, 17) - 8.5) * 0.065 * ahead;
	return (
		HIGH_OF *
		Math.min(
			(0.25 * goes + fast) * (1 - Math.exp(-gone / LEAVES_IN)),
			0.165 * goes * (1 - Math.exp(-left / LANDS_IN)) +
				Math.max(0, left - 1.5) * 0.2,
		)
	);
};
// (And between two frames, `far` ft apart over the floor, he up in the one and down in
// the other: how much of its height it has, `off` of the way from where it is down.)
export const rising = (off: number, far: number, lands: boolean): number => {
	const by = far / (lands ? LANDS_IN : LEAVES_IN);
	return by < 0.01 ? off : (1 - Math.exp(-off * by)) / (1 - Math.exp(-by));
};

// HIS SHINS CLEAR OF EACH OTHER, as his legs are in the end: nowhere nearer than SHINS
// (feet, from the middle of one to the middle of the other). Where they are, the foot on
// its way then goes round by more, or - if they still are as it comes down, a man
// sliding who sets it down level with the other, across it - comes down further ahead or
// behind, whichever it is already, and goes there and on from there by as much.
const SHINS = 0.28;
const SHINS_MOST = 0.6;
const LOOKS = 4;
const TRIES = 4;
const NEAREST = new Float64Array(5);
// (At `u` of the way from frame t to the next: how near, which way the left one is off the
// right one on the floor, how far down each.)
const shinsAt = (X: Float64Array, t: number, u: number): number => {
	const f = t * N3;
	const g = f + (u > 0 ? N3 : 0);
	const at = (q: number) => X[f + q]! * (1 - u) + X[g + q]! * u;
	const kx = at(24) - at(27);
	const ky = at(25) - at(28);
	const kz = at(26) - at(29);
	const lx = at(30) - at(24);
	const ly = at(31) - at(25);
	const lz = at(32) - at(26);
	const rx = at(33) - at(27);
	const ry = at(34) - at(28);
	const rz = at(35) - at(29);
	const a = Math.max(1e-6, lx * lx + ly * ly + lz * lz);
	const e = Math.max(1e-6, rx * rx + ry * ry + rz * rz);
	const b = lx * rx + ly * ry + lz * rz;
	const c = lx * kx + ly * ky + lz * kz;
	const d = rx * kx + ry * ky + rz * kz;
	const den = a * e - b * b;
	let l = den > 1e-6 ? Math.max(0, Math.min(1, (b * d - c * e) / den)) : 0;
	const r = Math.max(0, Math.min(1, (b * l + d) / e));
	l = Math.max(0, Math.min(1, (b * r - c) / a));
	const x = kx + lx * l - rx * r;
	const y = ky + ly * l - ry * r;
	const z = kz + lz * l - rz * r;
	NEAREST[0] = x;
	NEAREST[1] = y;
	NEAREST[2] = l;
	NEAREST[3] = r;
	// (Across each other: square to them both, on the side it is off.)
	const nx = ly * rz - lz * ry;
	const ny = lz * rx - lx * rz;
	if (l > 0 && l < 1 && r > 0 && r < 1 && nx * nx + ny * ny > 0.05) {
		const side = nx * x + ny * y + (lx * ry - ly * rx) * z < 0 ? -1 : 1;
		NEAREST[0] = nx * side;
		NEAREST[1] = ny * side;
	}
	return Math.sqrt(x * x + y * y + z * z);
};
// (A foot goes so much further a frame for it, feet, at the most: over and back in one, it was
// thrown a foot aside.)
const ROUND_IT = 0.45;
const shared = (u: number) => u * u * (3 - 2 * u);
const shinsClear = (
	X: Float64Array,
	down: Uint8Array,
	n: number,
	past: number,
	last: number,
): void => {
	let tries = 0;
	let gone = 0;
	for (let t = past; t < last; t++) {
		if (shinsAt(X, t, 0) > SHINS && shinsAt(X, t - 1, 0.5) > SHINS) {
			continue;
		}
		// (One time they are: the furthest off it they are the way they are across.)
		let end = t;
		let near = Infinity;
		let at = t;
		for (let k = (t - 1) * LOOKS + 1; k <= (last - 1) * LOOKS; k++) {
			const d = shinsAt(X, Math.floor(k / LOOKS), (k % LOOKS) / LOOKS);
			if (d > SHINS && k > t * LOOKS) {
				break;
			}
			end = Math.ceil(k / LOOKS);
			if (d < near) {
				near = d;
				at = k / LOOKS;
			}
		}
		// (Whose foot: one on its way, or the one that came down last - not one down
		// since before this.)
		const mid = Math.max(past, Math.min(last - 1, Math.round(at)));
		const began = [0, 1].map((s) => {
			let b = mid;
			while (b >= past && down[b * 2 + s]) {
				b--;
			}
			return b + 1;
		});
		const s = began[0]! > began[1]! ? 0 : 1;
		const from = began[s]!;
		if (from <= past && down[mid * 2 + s]) {
			t = end;
			continue;
		}
		const up = !down[mid * 2 + s];
		// (Off the floor from b on, down c to e, up again till d.)
		let b = up ? mid : from - 1;
		while (b >= past && !down[b * 2 + s]) {
			b--;
		}
		let c = up ? mid : from;
		while (c < last && !down[c * 2 + s]) {
			c++;
		}
		let e = c;
		while (e + 1 < n && down[(e + 1) * 2 + s]) {
			e++;
		}
		let d = e + 1;
		while (d < last && !down[d * 2 + s]) {
			d++;
		}
		// (Still so as it comes down, all of that time before he is the game's again: there,
		// or else only on its way.)
		const moves = c < last && (e < last - 1 || last === n);
		const lands = moves && end >= c && shinsAt(X, c, 0) < SHINS;
		const on = lands ? c : at;
		const had = gone;
		near = shinsAt(X, Math.floor(on), on - Math.floor(on));
		const [wx, wy] = [NEAREST[0]!, NEAREST[1]!];
		const wide = Math.sqrt(wx * wx + wy * wy);
		const low = NEAREST[3 - s]!;
		if (near < SHINS && wide > 1e-4) {
			const wants = Math.min(
				SHINS_MOST,
				(SHINS + 0.02 - near) / (0.4 + 0.6 * low),
			);
			// (No more than it has the time for: it lands that much over where it is not
			// back by then, and that is gone again as it goes on.)
			const back = (by: number) => Math.max(c - on, (by + gone) / ROUND_IT);
			const left = (by: number) => shared(1 - (c - on) / back(by));
			let by = Math.min(
				wants,
				ROUND_IT * (on - b) - gone,
				moves ? Infinity : ROUND_IT * (c - on) - gone,
			);
			while (
				by > 0 &&
				moves &&
				(by + gone) * left(by) > ROUND_IT * (d - e) + 1e-6
			) {
				by -= 0.05;
			}
			by = Math.max(0, by);
			gone += by;
			const lies = left(0);
			const k = (by * (s === 1 ? 1 : -1)) / wide;
			const [, , ank, toe, heel] = SIDES[s]!;
			for (
				let q = Math.max(past, b + 1);
				by > 0 && q < (lies > 0 ? d : c) && q < last;
				q++
			) {
				const w =
					k *
					(q < on
						? shared((q - b) / (on - b))
						: q < c
							? shared(1 - (q - on) / back(0))
							: q <= e
								? lies
								: lies * shared((d - q) / (d - e)));
				for (const p of [ank, toe, heel]) {
					X[q * N3 + p * 3] = X[q * N3 + p * 3]! + wx * w;
					X[q * N3 + p * 3 + 1] = X[q * N3 + p * 3 + 1]! + wy * w;
				}
				legTo(X, q * N3, s as 0 | 1);
			}
		}
		// (Put out of the way of the one it may be in another's.)
		if (near < SHINS && gone > had && ++tries < TRIES) {
			t--;
			continue;
		}
		tries = 0;
		gone = 0;
		t = end;
	}
};
// HE COMES UP AS HE PUSHES. Who speeds up drives himself on with the leg behind him, and it
// is all but straight as it leaves the floor (film and markers: 153 to 167 degrees, his hips
// at .80 to .89 of a leg): not sure of just when, a network leaves it short by an inch. His
// hips come up by that, no more than so far (feet) and no higher than men who go (of a
// leg), from how hard he speeds up (ft/s2, and all of it from there).
const DRIVES = [2, 5] as const;
const DRIVEN = 0.985;
const RISES = 0.2;
const RISEN = 0.89;
const ANKLE_UP = 0.325;
// (Over its reach: how far the hip at `h` is above where a leg of that length, squared, lets it be.)
const over = (
	X: Float64Array,
	h: number,
	Q: Float64Array,
	f: number,
	full: number,
) => {
	const x = X[h]! - Q[f]!;
	const y = X[h + 1]! - Q[f + 1]!;
	return (
		X[h + 2]! - Q[f + 2]! - Math.sqrt(Math.max(full - x * x - y * y, 0.01))
	);
};
const comesUp = (
	X: Float64Array,
	goes: Float64Array[],
	bears: Float64Array,
	n: number,
	past: number,
	last: number,
	hz: number,
): Float64Array => {
	const rises = new Float64Array(n);
	const hips = (t: number, c: number) =>
		X[t * N3 + 18 + c]! + X[t * N3 + 21 + c]!;
	const pace = (a: number, b: number) =>
		(Math.sqrt(
			(hips(b, 0) - hips(a, 0)) ** 2 + (hips(b, 1) - hips(a, 1)) ** 2,
		) *
			hz) /
		2 /
		(b - a);
	for (const [s, [hip]] of SIDES.entries()) {
		const Q = goes[s]!;
		for (let t = past; t < last - 1; t++) {
			if (
				bears[t * 2 + s]! < 1 ||
				bears[t * 2 + 2 + s]! === 1 ||
				t < 4 ||
				t > n - 3
			) {
				continue;
			}
			const gains = ((pace(t, t + 2) - pace(t - 4, t - 2)) * hz) / 4;
			const hard = Math.min(1, (gains - DRIVES[0]) / (DRIVES[1] - DRIVES[0]));
			const h = t * N3 + hip * 3;
			const x = hips(t + 1, 0) - hips(t - 1, 0);
			const y = hips(t + 1, 1) - hips(t - 1, 1);
			const behind =
				((X[h]! - Q[t * 9]!) * x + (X[h + 1]! - Q[t * 9 + 1]!) * y) /
				Math.max(1e-6, Math.sqrt(x * x + y * y));
			if (hard <= 0 || behind < PAST_IT * LEG) {
				continue;
			}
			const short = -over(X, h, Q, t * 9, (DRIVEN * LEG) ** 2);
			const by =
				Math.min(RISES, short, RISEN * LEG + ANKLE_UP - hips(t, 2) / 2) *
				hard *
				Math.min(1, (t - past + 1) / 4);
			for (let q = t - 1; q <= t + 1; q++) {
				rises[q] = Math.max(rises[q]!, by);
			}
		}
	}
	return rises;
};
// (How fast he goes, ft/s, and how far that is the way he faces.)
const paceOf = (
	X: ArrayLike<number>,
	t: number,
	n: number,
	hz: number,
): [number, number] => {
	const [i, j] = [Math.max(0, t - 2), Math.min(n - 1, t + 2)];
	const by = (c: number) =>
		((X[j * N3 + c]! +
			X[j * N3 + 3 + c]! -
			X[i * N3 + c]! -
			X[i * N3 + 3 + c]!) *
			hz) /
		2 /
		Math.max(1, j - i);
	const [x, y] = [by(18), by(19)];
	const pace = Math.sqrt(x * x + y * y);
	const faces = facingOf(X, t * N3);
	return [
		pace,
		Math.max(
			0,
			(x * Math.cos(faces) + y * Math.sin(faces)) / Math.max(pace, 0.5),
		),
	];
};
// A FOOT GOES THERE ALL THE WAY, NOT AT THE LAST OF IT. Where it stands is where it is all
// the while it is down, and it is down a frame or two sooner than it was told (see
// quickSteps): what was left of its way, up to a foot and a half, it went in one frame, his
// leg snapping out from under him. So no frame of a step has more of it than EVENLY times
// its share - a real one, slow off the floor and slow onto it, goes that much quicker in the
// middle - and the rest goes to the others. (Off the floor and onto it it has less of a
// frame: STAYS.
// Up in a leap, both his soles higher than this, his feet go where he goes: left be.)
const EVENLY = 1.7;
// (As it comes down it goes half as quick again in the middle of that bit as all of it
// does: see selfAt.)
const ONTO = 2 / 3;
const LEAPS = 0.6;
const STEP_OF = 0.5;
// (And as long in the air as it takes to get there. The network's foot, told to be down,
// slides a little every frame: held still instead it had a foot and a half to go in the one
// frame it was up. So a step is let go of sooner, or comes down later - whichever his foot is
// further from where it stands - till the quickest of it is no more than a foot does by him:
// SWINGS feet a frame, and as he goes himself. Never both of them up for it longer than FLIES
// frames, nor down for less than TOUCHES of them.)
const SWINGS = [0.9, 1.3] as const;
const TOUCHES = 2;
const FLIES = 2;
const longEnough = (
	Q: Float64Array,
	P: Float64Array,
	X: Float64Array,
	held: Uint8Array,
	down: Uint8Array,
	s: number,
	past: number,
	last: number,
): void => {
	const off = (A: Float64Array, a: number, b: number) => {
		let x = 0;
		let y = 0;
		for (let p = 0; p < 9; p += 3) {
			x += Q[b * 9 + p]! - A[a * 9 + p]!;
			y += Q[b * 9 + p + 1]! - A[a * 9 + p + 1]!;
		}
		return Math.sqrt(x * x + y * y) / 3;
	};
	const on = (t: number) => held[t] === 1 || (t < past && !!down[t * 2 + s]);
	// (A frame of it, as he goes himself.)
	const most = (b: number, c: number) => {
		const x = X[c * N3 + 18]! - X[b * N3 + 18]!;
		const y = X[c * N3 + 19]! - X[b * N3 + 19]!;
		return SWINGS[0] + (SWINGS[1] * Math.sqrt(x * x + y * y)) / (c - b);
	};
	// (Him off the floor no longer than FLIES for it, this foot up at `t` as well.)
	const flies = (t: number) => {
		const other = (q: number) => !!down[q * 2 + 1 - s];
		if (other(t)) {
			return true;
		}
		let n = 1;
		for (let q = t - 1; q >= 0 && !other(q) && !on(q); q--) {
			n++;
		}
		for (let q = t + 1; q < last && !other(q) && !on(q); q++) {
			n++;
		}
		return n <= FLIES;
	};
	const lifts = (t: number) => {
		held[t] = 0;
		down[t * 2 + s] = 0;
		for (let i = 0; i < 9; i++) {
			Q[t * 9 + i] = P[t * 9 + i]!;
		}
	};
	for (let at = past; at < last; at++) {
		if (!on(at) || on(at - 1)) {
			continue;
		}
		let c = at;
		let b = c - 1;
		while (b >= past && !on(b)) {
			b--;
		}
		const far = off(Q, b, c);
		while ((EVENLY * far) / (c - b - STAYS) > most(b, c)) {
			// (Let go of sooner, or later down: with the other foot under him.)
			const sooner =
				b - TOUCHES >= 0 && b >= past && on(b - TOUCHES) && flies(b);
			const later = c + TOUCHES < last && held[c + TOUCHES] && flies(c);
			if (!sooner && !later) {
				break;
			}
			if (sooner && (!later || off(P, b, b) > off(P, c, c))) {
				lifts(b--);
			} else {
				lifts(c++);
			}
		}
		at = c;
		// (Still no time for it: it comes down short, no shorter than where it first
		// touched, and stands there.)
		const gone = off(Q, b, c);
		const over = gone - (most(b, c) * (c - b - STAYS)) / EVENLY;
		if (over <= 0) {
			continue;
		}
		let x = 0;
		let y = 0;
		let px = 0;
		let py = 0;
		for (let p = 0; p < 9; p += 3) {
			x += (Q[b * 9 + p]! - Q[c * 9 + p]!) / 3;
			y += (Q[b * 9 + p + 1]! - Q[c * 9 + p + 1]!) / 3;
			px += (P[c * 9 + p]! - Q[c * 9 + p]!) / 3;
			py += (P[c * 9 + p + 1]! - Q[c * 9 + p + 1]!) / 3;
		}
		const k = Math.min(over, Math.max(0, (px * x + py * y) / gone)) / gone;
		for (let t = c; t < last && held[t]; t++) {
			for (let p = 0; p < 9; p += 3) {
				Q[t * 9 + p] = Q[t * 9 + p]! + x * k;
				Q[t * 9 + p + 1] = Q[t * 9 + p + 1]! + y * k;
			}
		}
	}
};
const evenly = (
	Q: Float64Array,
	on: (t: number) => boolean,
	high: (t: number) => number,
	past: number,
	last: number,
): void => {
	for (let c = past + 1; c <= last; c++) {
		// (Or still up as this ends: as far as that.)
		const lands = on(c);
		if (on(c - 1) || (!lands && c < last)) {
			continue;
		}
		let b = c - 1;
		while (b >= past && !on(b)) {
			b--;
		}
		const mid = (t: number, i: number) =>
			(Q[t * 9 + i]! + Q[t * 9 + 3 + i]! + Q[t * 9 + 6 + i]!) / 3;
		const goes: number[] = [];
		let far = 0;
		let up = 0;
		for (let t = b + 1; t <= c; t++) {
			up = Math.max(up, high(t));
			const x = mid(t, 0) - mid(t - 1, 0);
			const y = mid(t, 1) - mid(t - 1, 1);
			goes.push(Math.sqrt(x * x + y * y));
			far += goes.at(-1)!;
		}
		// (Off the floor as onto it: it stays there as long.)
		const from = b >= 0 && on(b);
		const share =
			(EVENLY * far) / (c - b - ((from ? 1 : 0) + (lands ? 1 : 0)) * STAYS);
		const most = (i: number) =>
			((lands && i === c - b - 1) || (from && i === 0)
				? (1 - STAYS) * ONTO
				: 1) * share;
		if (
			b < 0 ||
			far < STEP_OF ||
			up > LEAPS ||
			goes.every((l, i) => l <= most(i))
		) {
			continue;
		}
		const is = spread(goes, most);
		const was = Q.slice(b * 9, (c + 1) * 9);
		const along = alongIt(goes, is);
		for (let t = b + 1; t < c; t++) {
			const k = Math.floor(along[t - b - 1]!);
			const u = along[t - b - 1]! - k;
			for (let i = 0; i < 9; i++) {
				// (As high as it was by then.)
				if (i % 3 < 2) {
					const v = was[k * 9 + i]!;
					Q[t * 9 + i] = v + (was[(k + 1) * 9 + i]! - v) * u;
				}
			}
		}
	}
};
export const feetHeld = (
	X: Float64Array,
	down: Uint8Array,
	n: number,
	past: number,
	last = n,
	hz = 15,
): void => {
	// (The network's man is a hand shorter in the leg than the one drawn: his bones as
	// long as they are, his feet are as high over the floor as he had them.)
	const low = (t: number, s: 0 | 1) =>
		Math.min(
			X[t * N3 + SIDES[s][3] * 3 + 2]!,
			X[t * N3 + SIDES[s][4] * 3 + 2]!,
		);
	for (let t = past; t < last; t++) {
		const was0 = low(t, 0);
		const was1 = low(t, 1);
		toLength(X, t * N3);
		for (let s: 0 | 1 = 0; s < 2; s++) {
			const up = (s === 0 ? was0 : was1) - low(t, s as 0 | 1);
			for (let p = 2; p < 5; p++) {
				const z = t * N3 + SIDES[s]![p]! * 3 + 2;
				X[z] = X[z]! + up;
			}
		}
	}
	// (How much of him each foot carries, a frame: all while it is held, less and less
	// as it is longer gone.)
	const bears = new Float64Array(n * 2);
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
			if (a >= past && b < last) {
				const v: number[] = [];
				for (let t = a; t <= b; t++) {
					v.push(slopeOf(P, t * 9));
				}
				v.sort((c, d) => c - d);
				const flat = Math.max(FLAT, v[(v.length - 1) >> 2]!);
				if (flat < slopeOf(fix, 0)) {
					rolled(fix, 0, flat);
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
			if (b < last && b < n - 1) {
				let slope = slopeOf(fix, 0);
				for (let t = Math.max(past, a, b - ROLLS + 1); t <= b; t++) {
					slope = Math.max(slope, slopeOf(P, t * 9));
					rolled(Q, t * 9, slope);
				}
			}
			// (He turns on it: see ROUND_ON. As he comes down on it, so it lands.)
			const turns = fix.slice();
			let round = 0;
			let face = facingOf(X, Math.max(0, past - 1, a - 1) * N3);
			for (let t = Math.max(past, a); t <= Math.min(b, last - 1); t++) {
				const faces = facingOf(X, t * N3);
				const most = Math.abs(wrapped(faces - face)) + ROUND_EASE;
				face = faces;
				const by = turnedOn(turns, faces, t === a ? Math.PI : most);
				round += by;
				if (round !== 0) {
					turnedBy(Q, t * 9, round);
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
		longEnough(Q, P, X, held, down, s, past, last);
		// (The frames either side of `t` he is down on it in, and how far the ball of it is
		// from there.)
		let before = -1;
		let after = -1;
		const spots = (t: number) => {
			if (before < 0 || before > t || t > after) {
				before = t;
				while (before >= 0 && !held[before] && !down[before * 2 + s]) {
					before--;
				}
				after = t;
				while (after < n && !held[after] && !down[after * 2 + s]) {
					after++;
				}
			}
		};
		const off = (t: number, k: number) =>
			k < 0 || k >= n
				? Infinity
				: Math.sqrt(
						(Q[t * 9 + 3]! - Q[k * 9 + 3]!) ** 2 +
							(Q[t * 9 + 4]! - Q[k * 9 + 4]!) ** 2,
					);
		for (let t = past; t < last; t++) {
			if (held[t]) {
				bears[t * 2 + s] = 1;
				continue;
			}
			for (const step of [-1, 1]) {
				for (let g = 1; g < EASE; g++) {
					const k = t + g * step;
					if (k < past || k >= n) {
						break;
					}
					if (held[k]) {
						bears[t * 2 + s] = Math.max(bears[t * 2 + s]!, eased(g));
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
		}
		evenly(
			Q,
			(t) => held[t] === 1 || ((t < past || t >= last) && !!down[t * 2 + s]),
			(t) => Math.min(low(t, 0), low(t, 1)) - SOLE,
			past,
			Math.min(last, n - 1),
		);
		for (let t = past; t < last; t++) {
			if (held[t]) {
				continue;
			}
			const [i, j] = [Math.max(0, t - 1), Math.min(n - 1, t + 1)];
			const goes = Math.sqrt(
				((mid(j, 0) - mid(i, 0)) / (j - i)) ** 2 +
					((mid(j, 1) - mid(i, 1)) / (j - i)) ** 2,
			);
			let till = 1;
			while (till < COMES_DOWN && t + till < n && !held[t + till]) {
				till++;
			}
			clearOf(Q, t * 9, goes, till);
			spots(t);
			const high =
				SOLE + soleHigh(off(t, before), off(t, after), ...paceOf(X, t, n, hz));
			const under = high - Math.min(Q[t * 9 + 5]!, Q[t * 9 + 8]!);
			if (under > 0) {
				for (let p = 2; p < 9; p += 3) {
					Q[t * 9 + p] = Q[t * 9 + p]! + under;
				}
			}
		}
		return Q;
	});
	// (HE GOES ON OVER IT: a foot behind him his leg is too short for is up on its toes as
	// far as that takes, as anybody's is who pushes off it. His hips held down to it
	// instead, nobody ever stood as tall as he was told to.)
	const full = ((THIGH + SHIN) * 0.993) ** 2;
	for (const [s, [hip]] of SIDES.entries()) {
		const Q = goes[s]!;
		for (let t = past; t < last; t++) {
			if (bears[t * 2 + s]! > 0) {
				upOnToes(Q, t * 9, X, t * N3 + hip * 3, full, bears[t * 2 + s]!);
			}
		}
	}
	// (His hips down as far as the longer reach asks, to a foot he stands on: one in the
	// air comes along with him instead. Else the leg swinging behind a runner, and both
	// feet of a man up for a ball, pull him down. One just let go hardly holds him.)
	const need = new Float64Array(n);
	for (const [s, [hip]] of SIDES.entries()) {
		const Q = goes[s]!;
		for (let t = past; t < last; t++) {
			const h = t * N3 + hip * 3;
			const x = X[h]! - Q[t * 9]!;
			const y = X[h + 1]! - Q[t * 9 + 1]!;
			const z = X[h + 2]! - Q[t * 9 + 2]!;
			if (z > 0) {
				const on = bears[t * 2 + s]!;
				need[t] = Math.max(
					need[t]!,
					(z - Math.sqrt(Math.max(full - x * x - y * y, 0.01))) * on * on * on,
				);
			}
		}
	}
	const most = need.map((v, t) =>
		Math.max(v, need[t - 1] ?? 0, need[t + 1] ?? 0),
	);
	const rises = comesUp(X, goes, bears, n, past, last, hz);
	const NEAR = [0.399, 0.242, 0.054, 0.0044];
	for (let t = past; t < last; t++) {
		let d = 0;
		let up = 0;
		for (let g = -3; g <= 3; g++) {
			const q = Math.max(0, Math.min(n - 1, t + g));
			d += NEAR[Math.abs(g)]! * most[q]!;
			up += NEAR[Math.abs(g)]! * rises[q]!;
		}
		d = Math.min(0.35, d);
		// (No higher than the legs he stands on reach.)
		for (const [s, [hip]] of SIDES.entries()) {
			if (up > 0 && bears[t * 2 + s]! > 0) {
				up = Math.min(
					up,
					Math.max(0, d - over(X, t * N3 + hip * 3, goes[s]!, t * 9, full)),
				);
			}
		}
		d -= up;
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
	shinsClear(X, down, n, past, last);
};
