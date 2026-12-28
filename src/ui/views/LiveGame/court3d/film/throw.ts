import type { Limb, V3 } from "../poses.ts";

// THE BALL THROWN, AND CAUGHT, BY HIS HANDS. A ball leaves a man's hands going
// as fast as they have brought it to, the way they were going: so the last of
// what his hands do with it is the way it flies - his arms bringing it up as
// they do on film, and quicker and quicker at the very end, up to its own speed
// as it leaves them - and then on after it, till his arms are out. And caught,
// it goes on the way it came a little, his hands giving with it.
//
// (Read off film fifteen times a second, the snap of a throw is all gone: his
// arms were out and still long before, and the ball took off by itself, from
// rest. Only the snap, though: all the way up to it is his arms' own. Pushed a
// foot and a half along the line it flew instead, a free throw went from over
// his forehead back down through his face first, and up again from there in a
// tenth of a second.)
//
// All of it in the way he moves himself (feet, seconds, his own speed taken
// out).

export type Vec = readonly [x: number, y: number, z: number];

// How long the snap of it is: the speed his arms had yet to go comes on over
// about this long, twice as long before that hardly any (ms).
export const SNAP = 48;
export const THROW_MOST = 500;
// And his arm out as far as it goes by then, over this long (ms).
const OUT_OVER = 260;

// What he has it in: each arm, and the ball, his own frame.
export type Hold = { armR: Limb; armL: Limb; ball: V3 };
export type Throw = {
	left: boolean;
	// How much further than his move he lets it go, his arm out (feet).
	far: V3;
	// How much faster it leaves him than his arms by themselves have it going
	// (feet a second).
	snap: V3;
	// How long he has had it by then (ms).
	had: number;
};
// WHERE HIS HANDS HAVE IT `ms` BEFORE IT LEAVES HIM: on from where his arms have
// it by themselves by so much (feet).
export const sentBy = ({ far, snap, had }: Throw, ms: number): V3 => {
	const out = 1 - ease(ms / Math.max(1, Math.min(OUT_OVER, had)));
	const back = (ms / 1000) * Math.exp(-ms / SNAP) * out;
	return {
		f: far.f * out - snap.f * back,
		s: far.s * out - snap.s * back,
		u: far.u * out - snap.u * back,
	};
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

// THE SNAP IS IN HIS WRISTS. His arms a filmed man's, they are already going as they
// throw it: what is left to bring it up to its own speed is his hands laid back under
// it and coming over, the ball up his fingers and off them. So much of it his forearms
// go with, no more - not drawn back down half a foot under him and flung up again in a
// twentieth of a second.
export const FOREARMS = 0.3;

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
