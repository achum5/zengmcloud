// HOW A MAN CARRIES HIMSELF ON HIS DRIBBLE, OFF GAME FILM. A dribble is all of
// him: his shoulder goes down behind the ball as his arm pushes it and comes
// up as it comes up, his other arm hangs and swings against it or is out
// between the ball and his man, he sits down into it and turns with it. Put
// together out of pieces - the legs of a man going without it, one arm bent
// after the ball, the other held as a picture of a dribble holds it - each
// goes to a time of its own, and he looked like nobody who can play.
//
// AND A MOVE IS ALL OF IT, from what sets it up to what it was for. A man gets
// down into his crossover because he is about to go, and stays down as he
// goes: 62 NBA men off a slow dribble into a burst had their hips and heads
// lowest as they went, still there most of a second on. So this keeps handlers
// as they were for whole stretches of a dribble (handlerFilm.ts) - trunk, both
// arms, how low he is, where the ball came down by him, for as long as he
// was seen with it, the times he took it across in the middle of them - and a
// man in the game goes through one of them for as many bounces as it is like
// his own: his pace and way at each, his turn, the hoop, his feet, where his
// man was, his beat, and the hand it is in. All of what he is going to do in
// those bounces is asked for at the first of them. (One man for each stretch
// in the one hand, he was another man after every crossover: nobody's move led
// to anything.)
//
// It is read by the BOUNCE, not by the clock: the ball is on the floor for him
// when it was for the man on film, whatever each one's beat, so his arms and
// his shoulders are always with the ball. Then as another, eased over as the
// ball is down.
//
// His trunk is laid on what bearing.ts says of his own path and feet, and so is
// the arm that hasn't the ball (it swings with his legs, and they are his own);
// the one that has goes with the ball, and is as it was. How he holds himself
// through it is that man's at any pace. What is quicker than that - his chest
// and hips going with each bounce and step - only as far as he is stood with
// it: running with the ball it goes with his own steps, not with that man's
// (see HIS BODY GOES WITH HIS FEET in evaluate.ts).
//
// (In a mirror, the other way round, where that man had it in the other hand.)

import { sameEverywhere } from "../sameMath.ts";
import { HANDLERS } from "./handlerFilm.ts";

// What they say of him, in this order: his trunk, his hips' line and height
// and how low he is for his pace (see tellLow), on top of what bearing.ts
// says; and his right arm and his left (see `armsOwn`).
const TRUNK = [
	"lean",
	"twist",
	"tilt",
	"hipTilt",
	"sideBend",
	"hips",
	"low",
] as const;
const PARTS = [
	...TRUNK,
	"shN",
	"elN",
	"abN",
	"elbowN",
	"shF",
	"elF",
	"abF",
	"elbowF",
] as const;
export const HANDLER_SAYS = PARTS.length;
export const HANDLER_TRUNK = TRUNK.length;
export const HANDLER_AT = Object.fromEntries(
	PARTS.map((k, i) => [k, i]),
) as Record<(typeof PARTS)[number], number>;
// (Which each is in a mirror, and which way round.)
const MIRROR = PARTS.map((k) =>
	PARTS.indexOf(
		(k.endsWith("N")
			? `${k.slice(0, -1)}F`
			: k.endsWith("F")
				? `${k.slice(0, -1)}N`
				: k) as (typeof PARTS)[number],
	),
);
const MIRROR_SIGN = PARTS.map((k) =>
	k === "twist" || k === "tilt" || k === "hipTilt" || k === "sideBend" ? -1 : 1,
);

// How he is going, as he is matched on it: ahead and to his left (feet a
// second, a typical man's), how fast he turns to his left (radians a second),
// how squarely he faces the hoop (see tellHoop), where his right foot and his
// left are in their steps (see stoodAt; not a number where he has none), where
// the nearest of theirs is off him, ahead and to his left (feet, no further
// than NEAR_MOST: he keeps it from that man), and where those two feet are off
// his hips, the same way.
export const HANDLER_TOLD = 12;
// (And, of those on film, where the ball came down.)
const FILM_TOLD = HANDLER_TOLD + 2;
const TOLD_SCALE = [5, 5, 20, 127, 127, 127, 10, 10, 25, 25, 25, 25, 25, 25];
const UNKNOWN = -128;
// (Which of those each is in a mirror, and which way round.)
const TOLD_MIRROR = [0, 1, 2, 3, 5, 4, 6, 7, 10, 11, 8, 9] as const;
const TOLD_SIGN = [1, -1, -1, 1, 1, 1, 1, -1, 1, -1, 1, -1] as const;
export const NEAR_MOST = 12;
const PACE_ALIKE = 1.3;
const PACE_MORE = 0.18;
const TURN_ALIKE = 1.4;
const HOOP_ALIKE = 0.6;
const NEAR_ALIKE = 1.6;
const FEET_ALIKE = 1.6;
const FOOT_ALIKE = 0.7;
const FEET_FROM = 3;
const FEET_ALL = 7;
// (A beat a third quicker or slower than his own counts as much as each of
// those.)
const BEAT_ALIKE = sameEverywhere(() => Math.log(4 / 3));
// (Which of those near enough is his pick, not always the nearest: see
// pieces.ts.)
const PICK = 0.1;
const HABIT = 0.4;
const ALIKE_ALL = 2.5;
// (What of his trunk goes quicker than this, in looks, is his bounces' and his
// steps', not how he holds himself.)
const HOLDS = 7;

type Men = {
	told: Float32Array;
	// How he was, look by look; and of his trunk, how he held himself.
	says: Float32Array;
	holds: Float32Array;
	// Each stretch's first look, how many it has, its bounces' first in `hits`,
	// how many of those, and its first in `told`.
	of: Int32Array;
	hits: Float32Array;
	// The hand before each stretch's first bounce, from each to the next, and
	// after its last: 0 his right, 1 his left, -1 nobody can tell. (One more
	// than it has bounces: each stretch's first, its first bounce's and its
	// place among them.)
	hands: Int8Array;
};
const OF = 5;
let men: Men | undefined;
const menNow = (): Men => {
	if (men) {
		return men;
	}
	const { lens, hands, scales, mids } = HANDLERS;
	const bytes = Uint8Array.from(atob(HANDLERS.data), (c) => c.charCodeAt(0));
	const film = new Int8Array(bytes.buffer);
	const n = lens.length;
	const of = new Int32Array(n * OF);
	let looks = 0;
	let hit = 0;
	let halves = 0;
	for (let s = 0; s < n; s++) {
		const bounces = hands[s]!.length - 1;
		of.set([looks, lens[s]!, hit, bounces, halves], s * OF);
		looks += lens[s]!;
		hit += bounces;
		halves += bounces * 2 - 1;
	}
	const told = new Float32Array(halves * FILM_TOLD);
	for (let i = 0; i < told.length; i++) {
		const v = film[i]!;
		told[i] = v === UNKNOWN ? Number.NaN : v / TOLD_SCALE[i % FILM_TOLD]!;
	}
	const says = new Float32Array(looks * HANDLER_SAYS);
	for (let i = 0; i < says.length; i++) {
		const k = i % HANDLER_SAYS;
		says[i] = mids[k]! + film[told.length + i]! * scales[k]!;
	}
	const holds = new Float32Array(looks * HANDLER_TRUNK);
	const far = HOLDS * 3;
	const by = Array.from({ length: far * 2 + 1 }, (_, i) =>
		Math.exp(-(((i - far) / HOLDS) ** 2) / 2),
	);
	const all = by.reduce((sum, w) => sum + w, 0);
	for (let s = 0; s < n; s++) {
		const first = of[s * OF]!;
		const last = first + of[s * OF + 1]! - 1;
		for (let k = 0; k < HANDLER_TRUNK; k++) {
			const at = (i: number) => says[i * HANDLER_SAYS + k]!;
			for (let i = first; i <= last; i++) {
				let v = 0;
				for (let j = -far; j <= far; j++) {
					// (On past either end of it as it was going there.)
					const x = i + j;
					v +=
						by[j + far]! *
						(x < first
							? 2 * at(first) - at(Math.min(last, 2 * first - x))
							: x > last
								? 2 * at(last) - at(Math.max(first, 2 * last - x))
								: at(x));
				}
				holds[i * HANDLER_TRUNK + k] = v / all;
			}
		}
	}
	men = {
		told,
		says,
		holds,
		of,
		hits: Float32Array.from(HANDLERS.hits),
		hands: Int8Array.from(hands.join(""), (h) =>
			h === "R" ? 0 : h === "L" ? 1 : -1,
		),
	};
	return men;
};

// Which stretch, from which bounce of it, how many of them, and whether in a
// mirror.
export type HandlerPiece = {
	of: number;
	from: number;
	beats: number;
	mirror: boolean;
};
// (Which look of it `beat` bounces on from that one is - on past its first or
// last, at the pace of the one there.)
const lookAt = (m: Men, piece: HandlerPiece, beat: number): number => {
	const o = piece.of * OF;
	const n = m.of[o + 3]!;
	const h = m.of[o + 2]!;
	const b = piece.from + beat;
	const i = Math.min(n - 2, Math.max(0, Math.floor(b)));
	const a = m.hits[h + i]!;
	const x = a + (m.hits[h + i + 1]! - a) * (b - i);
	return Math.min(m.of[o + 1]! - 1, Math.max(0, x));
};
const luck = (u: number, much: number): number =>
	Math.exp(much * Math.log(-Math.log(Math.min(0.9995, Math.max(0.0005, u)))));
const unit = (x: number): number => {
	const s = Math.sin(x * 127.1 + 311.7) * 43758.5453;
	return s - Math.floor(s);
};
// (What it costs going over from one man to another, over all the bounces of
// it: the longer he goes on as the one, the less. And one who takes it across
// where he does not, or does not where he does, at either end of it - his arm
// swung over in front of him for a ball that stays, or by his side as it goes
// over: as much as each of those.)
// And going over just as he takes it across, or the bounce after, that much
// more: it is the middle of his move.
const GOES_OVER = 20;
const GOES_ACROSS = 30;
const CROSS_ALIKE = 9;
const MIRRORED = new Float32Array(HANDLER_TOLD * 64);
// The one he dribbles as next: `told`, HANDLER_TOLD numbers for each half of a
// bounce, from the first of the bounces ahead of him on; `ms`, how long each
// of those is; `hands`, the hand he has it in (0 his right, 1 his left) before
// the first of them, through each, and after the last (-1: he hasn't it);
// `his` and `now`, numbers from 0 to 1, his own all game and this time's. (As
// many of them as that man had it in the same hands.)
export const pickHandler = (
	told: Float32Array,
	ms: readonly number[],
	hands: readonly number[],
	his: number,
	now: number,
): HandlerPiece => {
	const m = menNow();
	const all = ms.length;
	for (let i = 0; i < (all * 2 + 1) * HANDLER_TOLD; i++) {
		const k = i % HANDLER_TOLD;
		MIRRORED[i] = told[i - k + TOLD_MIRROR[k]!]! * TOLD_SIGN[k]!;
	}
	const stretches = m.of.length / OF;
	const piece = { of: 0, from: 0, beats: 1, mirror: false };
	let best = Number.POSITIVE_INFINITY;
	for (let s = 0; s < stretches; s++) {
		const o = s * OF;
		const hit = m.of[o + 2]!;
		const last = m.of[o + 3]! - 1;
		// (Its hands: from the one before its first bounce.)
		const had = hit + s;
		const kin = luck(unit(his * 97 + s * 1.37), PICK * HABIT * 3);
		for (let from = 0; from < last; from++) {
			const first = m.hands[had + from + 1]!;
			const mirror = first !== hands[1];
			const flip = mirror ? 1 : 0;
			let beats = 1;
			while (
				beats < all &&
				from + beats < last &&
				(m.hands[had + from + beats + 1]! ^ flip) === hands[beats + 1]
			) {
				beats++;
			}
			const n = beats * 2 + 1;
			const rather = kin * luck(unit(now * 89 + s * 2.11 + from * 7.3), PICK);
			const most = (best / rather - ALIKE_ALL) * n;
			// (Taken across into the first of them, and out of the last, or not.)
			const before = m.hands[had + from]!;
			const after = m.hands[had + from + beats + 1]!;
			const odd =
				(before >= 0 && hands[0]! >= 0 && (before ^ flip) !== hands[0]
					? 1
					: 0) +
				(after >= 0 &&
				hands[beats + 1]! >= 0 &&
				(after ^ flip) !== hands[beats + 1]
					? 1
					: 0);
			const across =
				hands[beats + 1]! >= 0 &&
				(hands[beats + 1] !== hands[beats] ||
					(hands[beats - 1]! >= 0 && hands[beats - 1] !== hands[beats]));
			let far =
				((GOES_OVER + (across ? GOES_ACROSS : 0) + CROSS_ALIKE * odd) * n) /
				beats;
			for (let k = 0; k < beats && far < most; k++) {
				const long =
					(m.hits[hit + from + k + 1]! - m.hits[hit + from + k]!) *
					HANDLERS.every;
				const d = Math.log(long / ms[k]!) / BEAT_ALIKE;
				far += (d * d * n) / beats;
			}
			const he = mirror ? MIRRORED : told;
			const f0 = (m.of[o + 4]! + from * 2) * FILM_TOLD;
			for (let k = 0; k < n && far < most; k++) {
				const f = f0 + k * FILM_TOLD;
				const u = k * HANDLER_TOLD;
				const pace = Math.hypot(he[u]!, he[u + 1]!);
				const alike = PACE_ALIKE + PACE_MORE * pace;
				const d0 = (m.told[f]! - he[u]!) / alike;
				const d1 = (m.told[f + 1]! - he[u + 1]!) / alike;
				const d2 = (m.told[f + 2]! - he[u + 2]!) / TURN_ALIKE;
				const d3 = (m.told[f + 3]! - he[u + 3]!) / HOOP_ALIKE;
				far += d0 * d0 + d1 * d1 + d2 * d2 + d3 * d3;
				// (A man twice as far off is as much further off at any distance.
				// Where nobody can tell where his was, as far off as most are.)
				const nearF = m.told[f + 6]!;
				if (Number.isNaN(nearF)) {
					far += NEAR_NOT;
				} else {
					const nearS = m.told[f + 7]!;
					const off =
						(Math.hypot(nearF, nearS) + Math.hypot(he[u + 6]!, he[u + 7]!)) / 2;
					const near = NEAR_ALIKE / (1 + off / 2);
					const d6 = near * (nearF - he[u + 6]!);
					const d7 = near * (nearS - he[u + 7]!);
					far += Math.min(NEAR_FAR, d6 * d6 + d7 * d7);
				}
				for (let foot = 8; foot < 12; foot++) {
					const d8 = (m.told[f + foot]! - he[u + foot]!) / FOOT_ALIKE;
					far += Number.isNaN(d8) ? 0 : d8 * d8;
				}
				const steps = Math.min(
					1,
					Math.max(0, (pace - FEET_FROM) / (FEET_ALL - FEET_FROM)),
				);
				for (let foot = 4; foot < 6 && steps > 0; foot++) {
					if (!Number.isNaN(he[u + foot]!)) {
						far +=
							(steps *
								(1 - Math.cos(Math.PI * (m.told[f + foot]! - he[u + foot]!)))) /
							(FEET_ALIKE * FEET_ALIKE);
					}
				}
			}
			if (far < most) {
				best = (far / n + ALIKE_ALL) * rather;
				piece.of = s;
				piece.from = from;
				piece.beats = beats;
				piece.mirror = mirror;
			}
		}
	}
	return piece;
};
const NEAR_NOT = 2;
const NEAR_FAR = 12;

// HOW MUCH OF AN ARM IS THE BALL'S, `u` of the way from one bounce to the next
// (0 to 1) in the hand `now`, `was` the one before and `next` the one after (0
// his right, 1 his left): all of it while it has it, and over from the one to
// the other as it comes across. The rest of it is his own, swinging as
// bearing.ts has it. (The film's were taken apart so too: see phr2.py.)
const COMES_OVER = 0.4;
const over = (x: number): number => {
	const u = Math.min(1, Math.max(0, x));
	return u * u * (3 - 2 * u);
};
export const armIsBalls = (
	arm: 0 | 1,
	u: number,
	was: number,
	now: number,
	next: number,
): number =>
	now === arm
		? 1
		: Math.max(
				was === arm ? 1 - over(u / COMES_OVER) : 0,
				next === arm ? over(1 - (1 - u) / COMES_OVER) : 0,
			);

// How he was, `beat` bounces on from the first of it: HANDLER_SAYS numbers of
// it into `out`, `stood` how much of what his trunk does quicker than he holds
// himself; and into `free`, how much of his right arm and of his left lies on
// top of what bearing.ts says of it.
export const playHandler = (
	piece: HandlerPiece,
	beat: number,
	stood: number,
	out: Float32Array,
	free: [number, number],
) => {
	const m = menNow();
	const bounce = Math.max(
		0,
		Math.min(m.of[piece.of * OF + 3]! - 2, Math.floor(piece.from + beat)),
	);
	const had = m.of[piece.of * OF + 2]! + piece.of + bounce;
	for (const arm of [0, 1] as const) {
		free[piece.mirror ? 1 - arm : arm] =
			1 -
			armIsBalls(
				arm,
				piece.from + beat - bounce,
				m.hands[had]!,
				m.hands[had + 1]!,
				m.hands[had + 2]!,
			);
	}
	const first = m.of[piece.of * OF]!;
	const last = m.of[piece.of * OF + 1]! - 1;
	const x = lookAt(m, piece, beat);
	const i = Math.max(0, Math.min(last - 1, Math.floor(x)));
	const u = x - i;
	const look = (k: number) => first + Math.min(last, Math.max(0, k));
	const o0 = look(i - 1);
	const o1 = look(i);
	const o2 = look(i + 1);
	const o3 = look(i + 2);
	const w0 = ((2 - u) * u - 1) * u * 0.5;
	const w1 = ((3 * u - 5) * u * u + 2) * 0.5;
	const w2 = ((4 - 3 * u) * u + 1) * u * 0.5;
	const w3 = (u - 1) * u * u * 0.5;
	const { says, holds } = m;
	for (let k = 0; k < HANDLER_SAYS; k++) {
		let v =
			says[o0 * HANDLER_SAYS + k]! * w0 +
			says[o1 * HANDLER_SAYS + k]! * w1 +
			says[o2 * HANDLER_SAYS + k]! * w2 +
			says[o3 * HANDLER_SAYS + k]! * w3;
		if (k < HANDLER_TRUNK) {
			const held =
				holds[o0 * HANDLER_TRUNK + k]! * w0 +
				holds[o1 * HANDLER_TRUNK + k]! * w1 +
				holds[o2 * HANDLER_TRUNK + k]! * w2 +
				holds[o3 * HANDLER_TRUNK + k]! * w3;
			v = held + (v - held) * stood;
		}
		if (piece.mirror) {
			out[MIRROR[k]!] = v * MIRROR_SIGN[k]!;
		} else {
			out[k] = v;
		}
	}
};
// And where the ball came down by him, ahead and out to the side of the hand it
// was in (feet), as it went from the one bounce to the next. (Where it came
// across, it was down in front of him, between the two: out to his side as at
// the other end of that bounce.)
const spotAt = (m: Men, s: number, bounce: number, end: 0 | 1, c: 0 | 1) =>
	m.told[
		(m.of[s * OF + 4]! + (bounce + end) * 2) * FILM_TOLD + HANDLER_TOLD + c
	]!;
export const spotHandled = (
	piece: HandlerPiece,
	beat: number,
	out: [number, number],
) => {
	const m = menNow();
	const s = piece.of;
	const b = piece.from + beat;
	const i = Math.max(0, Math.min(m.of[s * OF + 3]! - 2, Math.floor(b)));
	const u = Math.max(0, Math.min(1, b - i));
	const had = m.of[s * OF + 2]! + s + i;
	const hand = m.hands[had + 1]!;
	const came = m.hands[had]! === 1 - hand;
	const goes = m.hands[had + 2]! === 1 - hand;
	const f0 = spotAt(m, s, i, 0, 0);
	const s0 = spotAt(m, s, i, came && !goes ? 1 : 0, 1);
	const s1 = spotAt(m, s, i, goes && !came ? 0 : 1, 1);
	out[0] = f0 + (spotAt(m, s, i, 1, 0) - f0) * u;
	out[1] = (s0 + (s1 - s0) * u) * (hand === 1 ? 1 : -1);
};
