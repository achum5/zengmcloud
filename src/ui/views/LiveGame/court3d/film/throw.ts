import type { Limb, V3 } from "../poses.ts";
import { pow } from "../sameMath.ts";

// THE BALL THROWN, AND CAUGHT, BY HIS HANDS. A ball leaves a man's hands going
// as fast as they have brought it to, the way they were going: so the last of
// what his hands do with it is the way it flies, run back - from where they
// have it loaded, slowly at first, faster and faster, up to its own speed as it
// leaves them - and then on after it, till his arms are out. And caught, it
// goes on the way it came a little, his hands giving with it.
//
// (Read off film fifteen times a second, the snap of a throw is all gone: his
// arms were out and still long before, and the ball took off by itself, from
// rest.)
//
// All of it in the way he moves himself (feet, seconds, his own speed taken
// out).

export type Vec = readonly [x: number, y: number, z: number];

// How far back of where it leaves his hands they push it from (typical feet), as
// long as he has had it that long - and how it comes up to speed from there
// (from rest, by this power of the time gone).
export const LOADED = { pass: 1.5, shot: 1.45, soft: 1 } as const;
const PUSH = 2.4;
// (No less than this of it.)
const LOADED_LEAST = 0.45;
// (Never longer than this, however slow it leaves him: a lob, a finger roll.)
const PUSH_MOST = 260;
// And back there from wherever his move has it, over this long (ms).
const LOADS = 190;
export const THROW_MOST = 500;
// (No nearer the middle of him than this, his head and his chest: a ball thrown
// from over his head goes from in front of his face, not through it.)
const CLEAR = 0.8;

// What he has it in: each arm, and the ball, his own frame.
export type Hold = { armR: Limb; armL: Limb; ball: V3 };
export type Throw = {
	left: boolean;
	way: V3;
	pace: number;
	// How much further than his move he lets it go, his arm out.
	far: number;
	// From how far back he pushes it.
	back: number;
	// How long he has had it by then (ms).
	had: number;
	// Where his hands and the ball are as it leaves them, as his move has them,
	// off the shoulder of each arm - the ball, off the one's that it goes from.
	endR: V3;
	endL: V3;
	ball: V3;
};
const off = (p: V3, { root }: Limb): V3 => ({
	f: p.f - root.f,
	s: p.s - root.s,
	u: p.u - root.u,
});
// (`hold`: him as it leaves him; `had`: how long he has had it by then, ms.)
export const throwOf = (
	{ armR, armL, ball }: Hold,
	way: V3,
	pace: number,
	left: boolean,
	far: number,
	loaded: number,
	had: number,
): Throw => {
	// (Off the middle of his shoulders, along the way it goes till it is as near
	// him as it may be.)
	const f = ball.f + way.f * far - (armR.root.f + armL.root.f) / 2;
	const s = ball.s + way.s * far - (armR.root.s + armL.root.s) / 2;
	const flat = way.f * way.f + way.s * way.s;
	const along = f * way.f + s * way.s;
	const room = along * along - flat * (f * f + s * s - CLEAR * CLEAR);
	const clear =
		room > 0 && along > 0 ? (along - Math.sqrt(room)) / flat : Infinity;
	const time = had / (pushFor(pace, loaded) + LOADS);
	return {
		left,
		way,
		pace,
		far,
		had: Math.min(had, THROW_MOST),
		back: loaded * Math.max(LOADED_LEAST, Math.min(1, time, clear / loaded)),
		endR: off(armR.end, armR),
		endL: off(armL.end, armL),
		ball: off(ball, left ? armL : armR),
	};
};
// How long he pushes it, leaving at `v` (ms).
const pushFor = (v: number, back: number): number =>
	Math.min(PUSH_MOST, (1000 * PUSH * back) / Math.max(1, v));
// WHERE HIS HANDS HAVE IT `ms` BEFORE IT LEAVES HIM: straight back along the way
// it flies from there (feet) - and how much of them is there by then, not as his
// move has them. (His move's own way there was up, or round, or back, read off
// film fifteen times a second: the ball turned off it in the one frame.)
export const pushedBy = (
	th: Throw,
	ms: number,
): readonly [along: number, w: number] => {
	const D = pushFor(th.pace, th.back);
	const d = (th.pace * D) / (1000 * PUSH);
	const push = ms >= D ? d : d * (1 - pow(1 - ms / D, PUSH));
	// (None of them yet as he comes to have it.)
	const over = Math.min(LOADS, Math.max(1, th.had - D));
	return [th.far - push, 1 - ease((ms - D) / over)];
};

// `ms` after: how far on after it his hands go from where they were as it left
// them, at `v` (feet) - and how much of them is there, not as his move has them:
// out there a moment, and back.
const AFTER = 55;
const OUT_FOR = 130;
export const FOLLOW_MOST = 480;
export const followsBy = (
	ms: number,
	v: number,
): readonly [on: number, w: number] => [
	((v * ms) / 1000) * Math.exp(-ms / AFTER),
	1 - ease((ms - OUT_FOR) / (FOLLOW_MOST - OUT_FOR)),
];

// (And how much they go on from there as his arms do: none as it leaves them,
// all of it by then.)
const RIDES = 160;
export const ridesBy = (ms: number): number => ease(ms / RIDES);

// (His wrists over by then, how far: 0 as it leaves them.)
const SNAPS = 90;
export const snapsBy = (ms: number): number => ease(ms / SNAPS);
// His hand round to point that way, `w` of the way.
export const handTo = (l: Limb, to: V3, w: number): Limb => {
	const { end, tip } = l;
	if (!tip || w <= 0) {
		return l;
	}
	const f = tip.f - end.f;
	const s = tip.s - end.s;
	const u = tip.u - end.u;
	const long = Math.hypot(f, s, u);
	const all = Math.max(1e-6, Math.hypot(to.f, to.s, to.u));
	const x = f + ((to.f / all) * long - f) * w;
	const y = s + ((to.s / all) * long - s) * w;
	const z = u + ((to.u / all) * long - u) * w;
	const k = long / Math.max(1e-6, Math.hypot(x, y, z));
	return {
		...l,
		tip: { f: end.f + x * k, s: end.s + y * k, u: end.u + z * k },
	};
};

// And caught, coming at `v`: how far on it goes, his hands with it.
const GIVES = 48;
export const GIVE_MOST = 360;
export const givesBy = (ms: number, v: number): number =>
	ms >= GIVE_MOST
		? 0
		: ((v * ms) / 1000) *
			Math.exp(-ms / GIVES) *
			(1 - ease((ms - GIVE_MOST / 2) / (GIVE_MOST / 2)));

// His arm, its hand gone by so much (his own frame, feet): his elbow the way it
// was - or, his hand under his shoulder, down and a little out as much as it is
// `eased`, not up beside him as a wing. (No further than his arm goes. `to`: his
// elbow out that way, off his shoulder, if not as it is.)
const NEARLY_OUT = 0.88;
const DOWN_OUT = [-0.3, 0.42, -0.86] as const;
export const armSent = (l: Limb, by: V3, eased: number, to?: V3): Limb => {
	const { root, mid, tip } = l;
	const A = Math.hypot(mid.f - root.f, mid.s - root.s, mid.u - root.u);
	const B = Math.hypot(l.end.f - mid.f, l.end.s - mid.s, l.end.u - mid.u);
	let f = l.end.f + by.f - root.f;
	let s = l.end.s + by.s - root.s;
	let u = l.end.u + by.u - root.u;
	const far = Math.max(1e-6, Math.hypot(f, s, u));
	// (All but out, less and less further out for as much more.)
	// (Or as far out as it is.)
	const near = Math.min(
		(A + B) * 0.99,
		Math.max(
			(A + B) * NEARLY_OUT,
			Math.hypot(l.end.f - root.f, l.end.s - root.s, l.end.u - root.u),
		),
	);
	const over = (A + B) * 0.995 - near;
	const d = Math.max(
		Math.abs(A - B) * 1.02,
		far < near ? far : near + over * (1 - Math.exp((near - far) / over)),
	);
	f *= d / far;
	s *= d / far;
	u *= d / far;
	const end = { f: root.f + f, s: root.s + s, u: root.u + u };
	const along = (A * A - B * B + d * d) / (2 * d);
	const h = Math.sqrt(Math.max(0, A * A - along * along));
	const [uf, us, uu] = [f / d, s / d, u / d];
	// (Square to the line from his shoulder to his hand.)
	const square = (x: number, y: number, z: number): Vec => {
		const k = x * uf + y * us + z * uu;
		const out = [x - uf * k, y - us * k, z - uu * k] as const;
		const n = Math.max(1e-6, Math.hypot(...out));
		return [out[0] / n, out[1] / n, out[2] / n];
	};
	// (Turned round with his arm from where it was, not left where it was: his hand
	// gone up past his shoulder, that was behind it, and his elbow over to the
	// other side of his arm in a frame.)
	const w0 = Math.max(
		1e-6,
		Math.hypot(l.end.f - root.f, l.end.s - root.s, l.end.u - root.u),
	);
	const [vf, vs, vu] = [
		(l.end.f - root.f) / w0,
		(l.end.s - root.s) / w0,
		(l.end.u - root.u) / w0,
	];
	const [mf, ms, mu] = [mid.f - root.f, mid.s - root.s, mid.u - root.u];
	const on = mf * vf + ms * vs + mu * vu;
	const [nf, ns, nu] = [mf - on * vf, ms - on * vs, mu - on * vu];
	const turn =
		(nf * uf + ns * us + nu * uu) /
		Math.max(0.05, 1 + vf * uf + vs * us + vu * uu);
	const was = to
		? square(to.f, to.s, to.u)
		: square(
				nf - turn * (vf + uf),
				ns - turn * (vs + us),
				nu - turn * (vu + uu),
			);
	const side = root.s < 0 ? -1 : 1;
	const down = square(DOWN_OUT[0], side * DOWN_OUT[1], DOWN_OUT[2]);
	const w = eased * ease((0.35 - uu) / 0.7);
	const e = square(
		was[0] + (down[0] - was[0]) * w,
		was[1] + (down[1] - was[1]) * w,
		was[2] + (down[2] - was[2]) * w,
	);
	return {
		root,
		mid: {
			f: root.f + uf * along + e[0] * h,
			s: root.s + us * along + e[1] * h,
			u: root.u + uu * along + e[2] * h,
		},
		end,
		...(tip && {
			tip: {
				f: end.f + tip.f - l.end.f,
				s: end.s + tip.s - l.end.s,
				u: end.u + tip.u - l.end.u,
			},
		}),
	};
};

const ease = (x: number): number => {
	const u = Math.max(0, Math.min(1, x));
	return u * u * (3 - 2 * u);
};
