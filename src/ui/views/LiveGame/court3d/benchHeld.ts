// WHAT A MAN ON THE BENCH HAS IN HIS HAND (see benchLife.ts): his squeeze
// bottle, from the bottom of his reach down beside his chair for it, up to
// his mouth and down again; his towel, from the back of his chair, wiped
// over his face and back; his towel waved over his head, up out of his
// chair for a big play. Built in Blender (tools/court3d-arena/held.py)
// and drawn with the photographers' gear (see gpu/gear.ts), in his team's
// color: where it is in his hand, as his hand is posed.

import { BENCH_WATCHING } from "./benchLife.ts";
import { inHandsOf } from "./inHands.ts";
import type { PlayerState } from "./evaluate.ts";
import type { HandGrip } from "./sculpt.ts";
import {
	type AnimName,
	type Body,
	bodyOf,
	MESH_BUILD,
	mouthOf,
	type Skeleton,
	towelSwing,
	type V3,
} from "./poses.ts";

// Which piece, and over which of each act (its phase) it is in his hand.
const IN_HAND: Partial<
	Record<
		AnimName,
		{ piece: "bottle" | "towel" | "phone"; from: number; to: number }
	>
> = {
	benchDrink: { piece: "bottle", from: 0.19, to: 0.9 },
	benchTowel: { piece: "towel", from: 0.17, to: 0.86 },
	benchUpTowel: { piece: "towel", from: 0, to: 2 },
	sitCall: { piece: "phone", from: 0.06, to: 0.94 },
};
// And held up in both hands to look at (see inHands.ts), all the while:
// his phone, his hand of cards.
const UP_IN_HANDS: Partial<Record<AnimName, "phone" | "cards">> = {
	planePhone: "phone",
	standPhone: "phone",
	planeCards: "cards",
};
// THE COACH'S BOARD: on his knee in the huddle (see poses.ts coachBoard),
// its middle so far on past his knee, so far up off the top of his thigh,
// its far end tipped up so far (degrees) - and there and back, down at his
// side in his left hand, its top edge in it.
const BOARD_ON = 0.14;
const BOARD_OFF = 0.05;
const BOARD_TIP = (8 * Math.PI) / 180;
const BOARD_HUNG: V3 = { f: 0, s: 0.06, u: -0.34 };
// (Drawing on it, or up from it telling them: on his knee either way.)
const AT_BOARD: ReadonlySet<string> = new Set(["coachBoard", "coachTell"]);
const boardAt = (
	st: Pick<PlayerState, "anim" | "from">,
	sk: Skeleton,
	body: Body,
) => {
	// (How far down on his knee it is: as his body is.)
	const off = st.from?.w ?? 0;
	const w =
		(AT_BOARD.has(st.anim) ? 1 - off : 0) +
		(st.from && AT_BOARD.has(st.from.anim) ? off : 0);
	const { mid } = sk.legL;
	const hand = gripIn(sk.armL);
	const mix = (a: number, b: number) => a + (b - a) * w;
	return {
		at: {
			f: mix(hand.f + BOARD_HUNG.f, mid.f + BOARD_ON),
			s: mix(hand.s + BOARD_HUNG.s, mid.s),
			u: mix(hand.u + BOARD_HUNG.u, mid.u + body.thighR + BOARD_OFF),
		},
		X: norm({ f: 1, s: 0, u: Math.sin(BOARD_TIP) * w }),
		Z: norm({ f: -Math.sin(BOARD_TIP) * w, s: 1 - w, u: w }),
	};
};
export const HOLDING: ReadonlySet<string> = new Set([
	...Object.keys(IN_HAND),
	...Object.keys(UP_IN_HANDS),
]);
// His towel in his hand now (the white one round his neck, if he wears
// one - see wornBy - taken off it for this). (Its white.)
export const TOWEL_WHITE = [0.93, 0.93, 0.91] as const;
export const towelInHand = (
	st: Pick<PlayerState, "anim" | "phase">,
): boolean => {
	const h = IN_HAND[st.anim];
	return h?.piece === "towel" && st.phase >= h.from && st.phase <= h.to;
};

// (His hand round it: so far from his wrist out to his fingertips.)
const PALM = 0.45;
// The bottle tipped up to his mouth, its spout to it, once his hand is
// nearer it than the first of these (feet) - all the way by the second;
// upright, his hand any further from it.
const TIP_FROM = 1.3;
const TIP_BY = 0.6;
// His towel waved over his head, hanging from his fist: how far it swings
// out either way (degrees), with his arm (see poses.ts towelSwing).
const SWING_OUT = 30;

// His phone at his ear: so far in from the middle of his hand (feet).
const PHONE_IN = 0.07;

const norm = (v: V3): V3 => {
	const l = Math.hypot(v.f, v.s, v.u) || 1;
	return { f: v.f / l, s: v.s / l, u: v.u / l };
};

const gripIn = ({ end: w, tip: t = w }: Skeleton["armR"]): V3 => ({
	f: w.f + (t.f - w.f) * PALM,
	s: w.s + (t.s - w.s) * PALM,
	u: w.u + (t.u - w.u) * PALM,
});

// WHERE IT IS: its name (undefined: nothing in his hand now), and in `out`
// from `o` its sixteen numbers as gear.ts draws it (see PER_ONE) - where he
// is, its grip in his hand (his frame), its forward and its up there, and
// its color (`color`, his team's: red, green, blue 0 to 1). `sk` his
// skeleton as he is posed.
export const heldBy = (
	st: Pick<
		PlayerState,
		"x" | "y" | "z" | "yaw" | "anim" | "phase" | "mirror" | "from" | "board"
	>,
	sk: Skeleton,
	body: Body,
	color: readonly [number, number, number],
	out: Float32Array,
	o = 0,
): string | undefined => {
	const up = UP_IN_HANDS[st.anim];
	if (up) {
		const fr = inHandsOf(sk);
		return put(st, fr.o, fr.f, fr.u, color, out, o, up);
	}
	if (st.board) {
		const b = boardAt(st, sk, body);
		return put(st, b.at, b.X, b.Z, color, out, o, "board");
	}
	const h = IN_HAND[st.anim];
	if (!h || st.phase < h.from || st.phase > h.to) {
		return undefined;
	}
	// (The hand that does it: his right, or his left the other way round.)
	const arm = st.mirror ? sk.armL : sk.armR;
	const grip = gripIn(arm);
	if (h.piece === "phone") {
		// (At his ear: up it the way his fingers go, its face in to his head.)
		const X = norm({
			f: (arm.tip ?? arm.end).f - arm.end.f,
			s: (arm.tip ?? arm.end).s - arm.end.s,
			u: (arm.tip ?? arm.end).u - arm.end.u,
		});
		const to = {
			f: sk.head.f - grip.f,
			s: sk.head.s - grip.s,
			u: sk.head.u - grip.u,
		};
		const k = to.f * X.f + to.s * X.s + to.u * X.u;
		const Z = norm({ f: to.f - X.f * k, s: to.s - X.s * k, u: to.u - X.u * k });
		const at = {
			f: grip.f + Z.f * PHONE_IN,
			s: grip.s + Z.s * PHONE_IN,
			u: grip.u + Z.u * PHONE_IN,
		};
		return put(st, at, X, Z, color, out, o, h.piece);
	}
	let Z: V3 = { f: 0, s: 0, u: 1 };
	if (h.piece === "bottle") {
		const m = mouthOf(body, sk.head);
		const to = { f: m.f - grip.f, s: m.s - grip.s, u: m.u - grip.u };
		const d = Math.hypot(to.f, to.s, to.u) || 1;
		const k = Math.min(1, Math.max(0, (TIP_FROM - d) / (TIP_FROM - TIP_BY)));
		const e = k * k * (3 - 2 * k);
		Z = norm({
			f: (to.f / d) * e,
			s: (to.s / d) * e,
			u: 1 - e + (to.u / d) * e,
		});
	} else if (st.anim === "benchUpTowel") {
		// (Swung the other way from his hand as it goes out to his side and
		// back: its fist end that way, its foot out the other.)
		const a = ((SWING_OUT * Math.PI) / 180) * towelSwing(st.phase);
		const side = st.mirror ? 1 : -1;
		Z = { f: 0, s: side * Math.sin(a), u: Math.cos(a) };
	}
	// Its forward his, as near as it can be square to its up.
	const dot = Z.f;
	let X = { f: 1 - Z.f * dot, s: -Z.s * dot, u: -Z.u * dot };
	if (Math.hypot(X.f, X.s, X.u) < 1e-3) {
		X = { f: 0, s: 1, u: 0 };
	}
	return put(st, grip, norm(X), Z, color, out, o, h.piece);
};
// (A piece's sixteen numbers: see heldBy.)
const put = <P extends string>(
	st: Pick<PlayerState, "x" | "y" | "z" | "yaw">,
	at: V3,
	X: V3,
	Z: V3,
	color: readonly [number, number, number],
	out: Float32Array,
	o: number,
	piece: P,
): P => {
	out[o] = st.x;
	out[o + 1] = st.y;
	out[o + 2] = st.z;
	out[o + 3] = st.yaw;
	out[o + 4] = at.f;
	out[o + 5] = at.s;
	out[o + 6] = at.u;
	out[o + 7] = color[0];
	out[o + 8] = X.f;
	out[o + 9] = X.s;
	out[o + 10] = X.u;
	out[o + 11] = color[1];
	out[o + 12] = Z.f;
	out[o + 13] = Z.s;
	out[o + 14] = Z.u;
	out[o + 15] = color[2];
	return piece;
};

// A CAP IN HIS HANDS (see PlayerState.cap): by its band in his right hand,
// out past his fingers; between the two, its peak out in front of him; and
// up over his head with it, down onto it, where his own will be (see
// capGeo.ts). In two pieces, its front and peak and its panels, each its
// own color (`colors`, `outs`).
const CAP_BY = 0.38;
const CAP_LIFT = 0.04;
const CAP_ON = { f: 0.03, u: 0.85, over: 0.3 };
export const CAP_PIECES = ["cap", "capBack"] as const;
export const capBy = (
	st: Pick<PlayerState, "x" | "y" | "z" | "yaw" | "cap">,
	sk: Skeleton,
	body: Body,
	colors: readonly (readonly [number, number, number])[],
	outs: readonly Float32Array[],
): void => {
	const c = st.cap!;
	const R = gripIn(sk.armR);
	const L = gripIn(sk.armL);
	const { end, tip = end } = sk.armR;
	const way = norm({ f: tip.f - end.f, s: tip.s - end.s, u: tip.u - end.u });
	const mix = (a: number, b: number, w: number) => a + (b - a) * w;
	const inHand = (k: "f" | "s" | "u") =>
		mix(R[k] + way[k] * CAP_BY, (R[k] + L[k]) / 2, c.both);
	const o = {
		f: mix(inHand("f"), sk.head.f + CAP_ON.f, c.head),
		s: mix(inHand("s"), sk.head.s, c.head),
		u: mix(
			inHand("u") + CAP_LIFT,
			sk.head.u + body.headR * CAP_ON.u + CAP_ON.over * (1 - c.head),
			c.head,
		),
	};
	const X = { f: 1, s: 0, u: 0 };
	const Z = { f: 0, s: 0, u: 1 };
	for (const [i, piece] of CAP_PIECES.entries()) {
		put(st, o, X, Z, colors[i]!, outs[i]!, 0, piece);
	}
};

// HIS CHEST'S FRAME, as his body is carried in it (see meshBody.ts
// poseBones): from the middle of his shoulders, up his spine from his hips,
// out to his left square to that, and forward - his own frame.
export const chestFrame = (sk: Skeleton): { o: V3; f: V3; s: V3; u: V3 } => {
	const u = norm({
		f: sk.chest.f - sk.pelvis.f,
		s: sk.chest.s - sk.pelvis.s,
		u: sk.chest.u - sk.pelvis.u,
	});
	const l = {
		f: sk.armL.root.f - sk.armR.root.f,
		s: sk.armL.root.s - sk.armR.root.s,
		u: sk.armL.root.u - sk.armR.root.u,
	};
	const k = l.f * u.f + l.s * u.s + l.u * u.u;
	const s = norm({ f: l.f - u.f * k, s: l.s - u.s * k, u: l.u - u.u * k });
	return {
		o: {
			f: (sk.armL.root.f + sk.armR.root.f) / 2,
			s: (sk.armL.root.s + sk.armR.root.s) / 2,
			u: (sk.armL.root.u + sk.armR.root.u) / 2,
		},
		f: {
			f: s.s * u.u - s.u * u.s,
			s: s.u * u.f - s.f * u.u,
			u: s.f * u.s - s.s * u.f,
		},
		s,
		u,
	};
};

// A TOWEL ROUND HIS NECK (see benchLife.ts benchWorn), hung in Blender over
// the typical man's shoulders (tools/court3d-arena/held.py, from
// benchWorn.tool.test.ts): on his chest as it is posed, as much bigger or
// smaller round as his shoulders are than that man's, and as much taller -
// in `out` from `o` as heldBy has it.
const TYPICAL = bodyOf(undefined, undefined, MESH_BUILD);
export const wornBy = (
	st: Pick<PlayerState, "x" | "y" | "z" | "yaw">,
	sk: Skeleton,
	body: Body,
	color: readonly [number, number, number],
	out: Float32Array,
	o = 0,
): string => {
	const fr = chestFrame(sk);
	// (Its forward as long as he is round, its up as he is tall: so across
	// him the two together - see gear.ts.)
	const round = body.shoulderW / TYPICAL.shoulderW;
	const tall = body.H / TYPICAL.H;
	out[o] = st.x;
	out[o + 1] = st.y;
	out[o + 2] = st.z;
	out[o + 3] = st.yaw;
	out[o + 4] = fr.o.f;
	out[o + 5] = fr.o.s;
	out[o + 6] = fr.o.u;
	out[o + 7] = color[0];
	out[o + 8] = fr.f.f * round;
	out[o + 9] = fr.f.s * round;
	out[o + 10] = fr.f.u * round;
	out[o + 11] = color[1];
	out[o + 12] = fr.u.f * tall;
	out[o + 13] = fr.u.s * tall;
	out[o + 14] = fr.u.u * tall;
	out[o + 15] = color[2];
	return "towelWorn";
};

// HOW HIS HANDS ARE HELD (see sculpt.ts gripFor): round his bottle or his
// towel, the hand it is in; a fist pumped, fists rolled for a travel; a
// finger out at the man who did it; three fingers up for a three; a hand
// open, slapping the next man's; and sat watching or with them on his
// head, at rest - not spread. (Undefined: as anybody's.)
const FISTS = new Set<string>(["benchFist", "benchUpFist", "benchTravel"]);
const POINTING = new Set<string>(["benchPoint", "benchUpPoint"]);
const THREES = new Set<string>(["benchThree", "benchUpThree"]);
// (Both hands up with it.)
const BOTH = new Set<string>(["benchUpThree"]);
const AT_REST = new Set<string>([
	...BENCH_WATCHING,
	"benchHead",
	"benchDrop",
	"benchStretch",
	"benchWipe",
	"benchDrink",
	"benchTowel",
	"benchUpHead",
]);
export const benchGrip = (
	st: Pick<PlayerState, "anim" | "phase" | "mirror">,
	which: "R" | "L",
): HandGrip | undefined => {
	// (His right does it - his left, the other way round.)
	const own = which === (st.mirror ? "L" : "R");
	const h = IN_HAND[st.anim];
	if (h && own && st.phase >= h.from && st.phase <= h.to) {
		return "fist";
	}
	// (The coach's pen in his right, the edge of his board in his left.)
	if (AT_BOARD.has(st.anim)) {
		return own ? "point" : "relaxed";
	}
	if (FISTS.has(st.anim)) {
		return "fist";
	}
	// (His hand open for the other man's, slapping it.)
	if (st.anim === "benchUpFive") {
		return own ? "open" : "relaxed";
	}
	if (POINTING.has(st.anim) && own) {
		return "point";
	}
	if (THREES.has(st.anim) && (own || BOTH.has(st.anim))) {
		return "three";
	}
	return AT_REST.has(st.anim) ? "relaxed" : undefined;
};

// HIS PALM TURNED OUT TO THE NEXT MAN'S, slapping it (see poses.ts
// benchUpFive): how far (0 to 1) - his hand that does it, as it comes up to
// it and away again.
const PALM_OUT = [0.24, 0.4, 0.66, 0.82] as const;
export const benchPalmOut = (
	st: Pick<PlayerState, "anim" | "phase" | "mirror">,
	which: "R" | "L",
): number => {
	if (st.anim !== "benchUpFive" || which !== (st.mirror ? "L" : "R")) {
		return 0;
	}
	const [a, b, c, d] = PALM_OUT;
	const x = Math.min(
		Math.max(0, (st.phase - a) / (b - a)),
		Math.max(0, (d - st.phase) / (d - c)),
		1,
	);
	return x * x * (3 - 2 * x);
};
