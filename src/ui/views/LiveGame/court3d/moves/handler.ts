// HOW A MAN CARRIES HIMSELF ON HIS DRIBBLE, OFF GAME FILM. A dribble is all of
// him: his shoulder goes down behind the ball as his arm pushes it and comes
// up as it comes up, his other arm hangs and swings against it or is out
// between the ball and his man, he sits down into it and turns with it. Put
// together out of pieces - the legs of a man going without it, one arm bent
// after the ball, the other held as a picture of a dribble holds it - each
// goes to a time of its own, and he looked like nobody who can play.
//
// So this keeps handlers as they were: stretches of NBA men on their dribble
// (handlerFilm.ts), all of each one together - trunk, both arms, how low he
// is, where the ball came down by him - bounce by bounce. A man in the game
// dribbles as one of them did for some bounces, one who was going as he is:
// his pace and way, his turn, the hoop, his feet, where his man was, his
// beat. It is read by the BOUNCE, not by the clock: the ball is on the floor
// for him when it was for the man on film, whatever each one's beat, so his
// arms and his shoulders are always with the ball. Then as another, eased
// over as the ball is down - and where he takes it across to his other hand,
// as men who did.
//
// His trunk and his free arm are laid on what bearing.ts says of his own path
// and feet (that arm swings with his legs, and they are his own); the arm
// that has the ball goes with the ball, and is as it was.
// (His trunk only as far as he is stood with it: running with the ball his
// chest and hips go with his own steps, not with that man's - see HIS BODY
// GOES WITH HIS FEET in evaluate.ts.)
//
// (The ball in his right hand, all of it. In his left, the other way round.)

import { sameEverywhere } from "../sameMath.ts";
import { HANDLERS } from "./handlerFilm.ts";

// What they say of him, in this order: his trunk, his hips' line and height
// and how low he is for his pace (see tellLow), on top of what bearing.ts says; his free
// arm, on top of it too; the arm with the ball; and where it hits the floor
// (feet from his hips, out in front of him and out to its side).
const PARTS = [
	"lean",
	"twist",
	"tilt",
	"hipTilt",
	"sideBend",
	"hips",
	"low",
	"shF",
	"elF",
	"abF",
	"elbowF",
	"shN",
	"elN",
	"abN",
	"elbowN",
	"spotF",
	"spotS",
] as const;
export const HANDLER_SAYS = PARTS.length;
export const HANDLER_AT = Object.fromEntries(
	PARTS.map((k, i) => [k, i]),
) as Record<(typeof PARTS)[number], number>;

// How he is going, as he is matched on it: ahead and to the side the ball is
// on (feet a second, a typical man's), how fast he turns to that side
// (radians a second), how squarely he faces the hoop (see tellHoop), where the
// foot on the ball's side and the other are in their steps (see stoodAt; not
// a number where he has none), where the nearest of theirs is off him, out in
// front and to the side the ball is on (feet, no further than NEAR_MOST: he
// keeps it from that man), and where those two feet are off his hips, the same
// way.
export const HANDLER_TOLD = 12;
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

// How low a man rides and how far over he is, all through his stretch, is
// not taken off him: that is the game's man's own, by what he is up against
// (moves/rides.ts). Of these only what he did about it is.
const RIDES = [HANDLER_AT.lean, HANDLER_AT.hips, HANDLER_AT.low] as const;

type Men = {
	told: Float32Array;
	says: Int8Array;
	scale: Float32Array;
	mid: Float32Array;
	// Each stretch's first look, how many it has, its bounces' first in `hits`,
	// how many of those.
	of: Int32Array;
	hits: Float32Array;
	// How each stretch's man rode, all through it, of RIDES (see playHandler).
	rode: Float32Array;
};
let men: Men | undefined;
const menNow = (): Men => {
	if (men) {
		return men;
	}
	const { lens, counts } = HANDLERS;
	const bytes = Uint8Array.from(atob(HANDLERS.data), (c) => c.charCodeAt(0));
	const film = new Int8Array(bytes.buffer);
	const n = lens.length;
	const of = new Int32Array(n * 4);
	let looks = 0;
	let hit = 0;
	for (let s = 0; s < n; s++) {
		of[s * 4] = looks;
		of[s * 4 + 1] = lens[s]!;
		of[s * 4 + 2] = hit;
		of[s * 4 + 3] = counts[s]!;
		looks += lens[s]!;
		hit += counts[s]!;
	}
	const told = new Float32Array(looks * HANDLER_TOLD);
	for (let i = 0; i < looks; i++) {
		const o = i * HANDLER_TOLD;
		told[o] = film[o]! / 5;
		told[o + 1] = film[o + 1]! / 5;
		told[o + 2] = film[o + 2]! / 20;
		told[o + 3] = film[o + 3]! / 127;
		told[o + 4] = film[o + 4]! / 127;
		told[o + 5] = film[o + 5]! / 127;
		told[o + 6] = film[o + 6]! / 10;
		told[o + 7] = film[o + 7]! / 10;
		for (let k = 8; k < 12; k++) {
			told[o + k] = film[o + k]! / 25;
		}
	}
	const says = film.slice(looks * HANDLER_TOLD);
	const rode = new Float32Array(n * RIDES.length);
	for (let s = 0; s < n; s++) {
		RIDES.forEach((k, r) => {
			let sum = 0;
			for (let i = 0; i < lens[s]!; i++) {
				sum += says[(of[s * 4]! + i) * HANDLER_SAYS + k]!;
			}
			rode[s * RIDES.length + r] = (sum / lens[s]!) * HANDLERS.scales[k]!;
		});
	}
	men = {
		told,
		says,
		rode,
		scale: Float32Array.from(HANDLERS.scales),
		mid: Float32Array.from(HANDLERS.mids),
		of,
		hits: Float32Array.from(HANDLERS.hits),
	};
	return men;
};

// Which stretch, from which bounce of it, and how many of them.
export type HandlerPiece = { of: number; from: number; beats: number };
// (Which look of it `beat` bounces on from that one is - on past its first or
// last, at the pace of the one there.)
const lookAt = (m: Men, piece: HandlerPiece, beat: number): number => {
	const o = piece.of * 4;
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
// Taken across to the hand that has it, on the first bounce; out of it, on the
// last.
export const CROSS_IN = 1;
export const CROSS_OUT = 2;
// (What it costs going over from one man to another, and one who takes it
// across where he does not or does not where he does - his arm swung over in
// front of him for a ball that stays, or by his side as it goes over: as much
// as each of those, over all the bounces of it.)
const GOES_OVER = 1.6;
const CROSS_ALIKE = 9;
// The one he dribbles as next: `told`, HANDLER_TOLD numbers for each half of a
// bounce, from the first of the bounces he has in this hand on; `ms`, how long
// each of those is; `cross`, whether he takes it across into them and out of
// them; `his` and `now`, numbers from 0 to 1, his own all game and this
// time's. (As many of them as that man has.)
export const pickHandler = (
	told: Float32Array,
	ms: readonly number[],
	cross: number,
	his: number,
	now: number,
): HandlerPiece => {
	const m = menNow();
	const all = ms.length;
	const stretches = m.of.length / 4;
	const piece = { of: 0, from: 0, beats: 1 };
	let best = Number.POSITIVE_INFINITY;
	const at = { of: 0, from: 0, beats: 1 };
	for (let s = 0; s < stretches; s++) {
		at.of = s;
		const o = s * 4;
		const last = m.of[o + 3]! - 1;
		const his0 = HANDLERS.cross[s]!;
		const kin = luck(unit(his * 97 + s * 1.37), PICK * HABIT * 3);
		for (let from = 0; from < last; from++) {
			at.from = from;
			const beats = Math.min(all, last - from);
			const n = beats * 2 + 1;
			const rather = kin * luck(unit(now * 89 + s * 2.11 + from * 7.3), PICK);
			const most = (best / rather - ALIKE_ALL) * n;
			const into = from === 0 ? his0 & CROSS_IN : 0;
			const outOf = from + beats === last ? his0 & CROSS_OUT : 0;
			const odd =
				(into === (cross & CROSS_IN) ? 0 : 1) +
				(outOf === (beats === all ? cross & CROSS_OUT : 0) ? 0 : 1);
			let far = ((GOES_OVER + CROSS_ALIKE * odd) * n) / beats;
			for (let k = 0; k < beats && far < most; k++) {
				const h = m.of[o + 2]! + from + k;
				const long = (m.hits[h + 1]! - m.hits[h]!) * HANDLERS.every;
				const d = Math.log(long / ms[k]!) / BEAT_ALIKE;
				far += (d * d * n) / beats;
			}
			for (let k = 0; k < n && far < most; k++) {
				const f = (m.of[o]! + Math.round(lookAt(m, at, k / 2))) * HANDLER_TOLD;
				const u = k * HANDLER_TOLD;
				const pace = Math.hypot(told[u]!, told[u + 1]!);
				const alike = PACE_ALIKE + PACE_MORE * pace;
				const d0 = (m.told[f]! - told[u]!) / alike;
				const d1 = (m.told[f + 1]! - told[u + 1]!) / alike;
				const d2 = (m.told[f + 2]! - told[u + 2]!) / TURN_ALIKE;
				const d3 = (m.told[f + 3]! - told[u + 3]!) / HOOP_ALIKE;
				// (A man twice as far off is as much further off at any distance.)
				const off =
					(Math.hypot(m.told[f + 6]!, m.told[f + 7]!) +
						Math.hypot(told[u + 6]!, told[u + 7]!)) /
					2;
				const near = NEAR_ALIKE / (1 + off / 2);
				const d6 = near * (m.told[f + 6]! - told[u + 6]!);
				const d7 = near * (m.told[f + 7]! - told[u + 7]!);
				far += d0 * d0 + d1 * d1 + d2 * d2 + d3 * d3 + d6 * d6 + d7 * d7;
				for (let foot = 8; foot < 12; foot++) {
					const d8 = (m.told[f + foot]! - told[u + foot]!) / FOOT_ALIKE;
					far += Number.isNaN(d8) ? 0 : d8 * d8;
				}
				const steps = Math.min(
					1,
					Math.max(0, (pace - FEET_FROM) / (FEET_ALL - FEET_FROM)),
				);
				for (let foot = 4; foot < 6 && steps > 0; foot++) {
					if (!Number.isNaN(told[u + foot]!)) {
						far +=
							(steps *
								(1 -
									Math.cos(Math.PI * (m.told[f + foot]! - told[u + foot]!)))) /
							(FEET_ALIKE * FEET_ALIKE);
					}
				}
			}
			if (far < most) {
				best = (far / n + ALIKE_ALL) * rather;
				piece.of = s;
				piece.from = from;
				piece.beats = beats;
			}
		}
	}
	return piece;
};

// How he was, `beat` bounces on from the first of it: `w` of it more in `out`,
// HANDLER_SAYS numbers.
export const playHandler = (
	piece: HandlerPiece,
	beat: number,
	w: number,
	out: Float32Array,
) => {
	const m = menNow();
	const first = m.of[piece.of * 4]!;
	const last = m.of[piece.of * 4 + 1]! - 1;
	const x = lookAt(m, piece, beat);
	const i = Math.max(0, Math.min(last - 1, Math.floor(x)));
	const u = x - i;
	const look = (k: number) =>
		(first + Math.min(last, Math.max(0, k))) * HANDLER_SAYS;
	const o0 = look(i - 1);
	const o1 = look(i);
	const o2 = look(i + 1);
	const o3 = look(i + 2);
	const w0 = ((2 - u) * u - 1) * u * 0.5;
	const w1 = ((3 * u - 5) * u * u + 2) * 0.5;
	const w2 = ((4 - 3 * u) * u + 1) * u * 0.5;
	const w3 = (u - 1) * u * u * 0.5;
	const { says, scale, mid } = m;
	for (let k = 0; k < HANDLER_SAYS; k++) {
		const v =
			says[o0 + k]! * w0 +
			says[o1 + k]! * w1 +
			says[o2 + k]! * w2 +
			says[o3 + k]! * w3;
		out[k] = out[k]! + (mid[k]! + v * scale[k]!) * w;
	}
	RIDES.forEach((k, r) => {
		out[k] = out[k]! - (mid[k]! + m.rode[piece.of * RIDES.length + r]!) * w;
	});
};
