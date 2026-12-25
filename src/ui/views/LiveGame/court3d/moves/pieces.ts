// WHAT A MAN DOES OF HIS OWN AS HE GOES, OFF GAME FILM. How he goes says how
// men carry themselves going so, and bearing.ts has that: the middle of all of
// them, at every step of his. It is no man's. Of two men jogging back side by
// side one has his hands up by his chest and lets them fall, one swings a
// long arm and shakes it out - and of what a man's arms do in a second or two,
// what he does with his feet says a fifth. The rest was left out, and ten men
// stood and ran with their arms hung where the middle of all men's hang.
//
// So this keeps the rest as men did it: stretches of a hundred and some of
// them (piecesFilm.ts, two to eight seconds each), how his trunk, his arms,
// the turn of his hips and the height of them went against what bearing.ts says of a man on his
// path and his feet - all of him together, as it went, never one joint of one
// and one of another. A man in the game does as one of them did for a couple
// of seconds, one who was going as he is: his pace, his way, turning as he
// turns, his feet coming down as his do. Then as another, eased over. It is
// laid on what bearing.ts says of his own path and his own feet, so his arms
// still swing with his legs and his feet are where he put them.

import { SAYS } from "./bearing.ts";
import { FILM } from "./piecesFilm.ts";

// What they say, in this order: these of SAYS - and how low he is for his
// pace, that bearing.ts is told (see tellLow).
const PARTS = [
	"lean",
	"twist",
	"tilt",
	"hipTilt",
	"legs",
	"shN",
	"elN",
	"abN",
	"wrN",
	"elbowN",
	"shF",
	"elF",
	"abF",
	"wrF",
	"elbowF",
	"hips",
	"low",
] as const;
export const PIECE_SAYS = PARTS.length;
export const PIECE_LOW = PIECE_SAYS - 1;
// Where each of them goes in SAYS (low is none of it) - and which are his
// arms.
export const PIECE_AT: readonly number[] = PARTS.map((k) =>
	(SAYS as readonly string[]).indexOf(k),
);
export const PIECE_ARMS: readonly boolean[] = PARTS.map(
	(k) => k !== "twist" && k !== "lean" && /[FN]$/.test(k),
);
// (The other way round: his right arm's his left's, turned and tipped the
// other way.)
const OTHER = PARTS.map((k) => {
	const o = k.endsWith("N")
		? `${k.slice(0, -1)}F`
		: k.endsWith("F")
			? `${k.slice(0, -1)}N`
			: k;
	const i = (PARTS as readonly string[]).indexOf(o);
	return i < 0 ? PARTS.indexOf(k) : i;
});
const SIGN = PARTS.map((k) =>
	k === "twist" || k === "tilt" || k === "hipTilt" || k === "legs" ? -1 : 1,
);

// Every one of them is a look at him this long after the one before (ms).
export const LOOK_MS = 100;
// How a man is going at a moment, as he is matched on it: ahead and to his
// left (feet a second, a typical man's), how fast he turns to his left (radians
// a second), how squarely he faces the hoop (see tellHoop), and where his
// right foot and his left are in their steps (see stoodAt; not a number where
// he has none).
export const PIECE_TOLD = 6;
const FILM_TOLD = 6;
const WIDTH = 8;
// (How near is alike: his pace - more of it the faster he goes - his turn,
// the hoop, his feet, those only of a man going, all of it from FEET_ALL.)
const PACE_ALIKE = 1.2;
const PACE_MORE = 0.2;
const TURN_ALIKE = 1.2;
const HOOP_ALIKE = 0.5;
const FEET_ALIKE = 0.9;
const FEET_FROM = 3;
const FEET_ALL = 7;
// How much of which one he does as is his own pick, over how alike they are -
// and of that, how much is the same all game: a few of them are who he moves
// like. (A share of how unlike the best of them is, never less than of ALIKE_ALL:
// with nobody quite like him, any of those near enough would do. The nearest
// always, every man sliding across on defense did as the one man on film who had
// slid so far.)
const PICK = 0.08;
const HABIT = 0.4;
const HABIT_COUNTS = 3;
const ALIKE_ALL = 3;
// (And each of them played as often as film has men so: `worn` off the ones
// who would be oftener - three of them were one man in six.)
const WORN = 0.01;

type Men = {
	// How each was going at each look, and how he was then.
	told: Float32Array;
	says: Int8Array;
	scale: Float32Array;
	// Whose look it is, how many of his are still to come, with it, and how
	// worn he is.
	man: Uint8Array;
	left: Uint8Array;
	worn: Float32Array;
};
let men: Men | undefined;
const menNow = (): Men => {
	if (men) {
		return men;
	}
	const { stretches, looks } = FILM;
	const bytes = Uint8Array.from(atob(FILM.data), (c) => c.charCodeAt(0));
	const film = new Int8Array(bytes.buffer);
	const told = new Float32Array(looks * WIDTH);
	const man = new Uint8Array(looks);
	const left = new Uint8Array(looks);
	for (let s = 0, i = 0; s < stretches; s++) {
		const n = bytes[s]!;
		for (let k = 0; k < n; k++, i++) {
			man[i] = s;
			left[i] = n - k;
		}
	}
	const from = stretches * 2;
	for (let i = 0; i < looks; i++) {
		const at = from + i * FILM_TOLD;
		tellLook(
			told,
			i,
			film[at]! / 5,
			film[at + 1]! / 5,
			film[at + 2]! / 20,
			film[at + 3]! / 127,
			film[at + 4]! / 127,
			film[at + 5]! / 127,
		);
	}
	men = {
		told,
		// (Its own, not the whole of what was read held on to for it.)
		says: film.slice(from + looks * FILM_TOLD),
		scale: Float32Array.from(FILM.scales),
		man,
		left,
		worn: Float32Array.from(film.subarray(stretches, from), (w) =>
			Math.exp(WORN * w),
		),
	};
	return men;
};
// One look, as it is matched.
const tellLook = (
	out: Float32Array,
	i: number,
	ahead: number,
	over: number,
	turn: number,
	hoop: number,
	right: number,
	left: number,
) => {
	const o = i * WIDTH;
	out[o] = ahead;
	out[o + 1] = over;
	out[o + 2] = turn / TURN_ALIKE;
	out[o + 3] = hoop / HOOP_ALIKE;
	out[o + 4] = Math.cos(Math.PI * right);
	out[o + 5] = Math.sin(Math.PI * right);
	out[o + 6] = Math.cos(Math.PI * left);
	out[o + 7] = Math.sin(Math.PI * left);
};

// Numbers spread as the biggest of many are, so the one picked is one of them
// as often as it is alike: how much less unlike him luck makes one, his own all
// game and this time's, read off from anywhere in them.
const LUCK = 1024;
let lucks: { habit: Float32Array; once: Float32Array } | undefined;
const lucksNow = () => {
	if (!lucks) {
		const of = (much: number) =>
			Float32Array.from({ length: LUCK }, (_, i) =>
				Math.exp(much * Math.log(-Math.log((((i * 611) % LUCK) + 0.5) / LUCK))),
			);
		lucks = {
			habit: of(PICK * HABIT * HABIT_COUNTS),
			once: of(PICK * (1 - HABIT)),
		};
	}
	return lucks;
};

// Whose piece, from which look of it, and which way round.
export type Piece = { look: number; turned: boolean };
const ALIKE = new Float32Array(16 * WIDTH);
const NEAR = new Float32Array(16);
const STEPS = new Float32Array(16);
// (Looked at every fourth of them first, then the ones between: one unlike him
// is found out soonest so.)
const ORDER = Array.from({ length: 16 }, (_, i) => i).sort(
	(a, b) =>
		(a % 4 === 0 ? 0 : a % 2 === 0 ? 1 : 2) -
			(b % 4 === 0 ? 0 : b % 2 === 0 ? 1 : 2) || a - b,
);
const AT = new Int32Array(16);
// The one he does as next: `told`, PIECE_TOLD numbers for each of `n` moments
// `every` looks apart, all he is to play it over; `long`, how many looks that
// is; `his` and `now`, numbers from 0 to 1, his own all game and this time's.
export const pickPiece = (
	told: Float32Array,
	n: number,
	every: number,
	long: number,
	his: number,
	now: number,
): Piece => {
	const m = menNow();
	const { habit, once } = lucksNow();
	let i = 0;
	for (const at of ORDER) {
		if (at >= n) {
			continue;
		}
		AT[i] = at * every * WIDTH;
		const o = at * PIECE_TOLD;
		const ahead = told[o]!;
		const over = told[o + 1]!;
		tellLook(
			ALIKE,
			i,
			ahead,
			over,
			told[o + 2]!,
			told[o + 3]!,
			told[o + 4]!,
			told[o + 5]!,
		);
		const pace = Math.hypot(ahead, over);
		NEAR[i] = 1 / (PACE_ALIKE + PACE_MORE * pace) ** 2;
		// (Up off the floor he has no step to match.)
		const stepping = told[o + 4]! + told[o + 5]!;
		STEPS[i] = Number.isNaN(stepping)
			? 0
			: Math.min(1, Math.max(0, (pace - FEET_FROM) / (FEET_ALL - FEET_FROM))) /
				(2 * FEET_ALIKE * FEET_ALIKE);
		i++;
	}
	const film = m.told;
	const looks = m.left.length;
	const a = Math.floor(his * LUCK);
	const b = Math.floor(now * LUCK * LUCK);
	let best = Number.POSITIVE_INFINITY;
	let look = 0;
	let turned = false;
	for (let i = 0; i < looks; i++) {
		if (m.left[i]! < long) {
			continue;
		}
		const who = m.man[i]!;
		const kin = habit[(a + who * 377) % LUCK]! * m.worn[who]!;
		for (let way = 0; way < 2; way++) {
			// (No further once it is more unlike him than the best of them, for
			// all he would rather.)
			const rather = kin * once[(b + (i * 2 + way) * 389) % LUCK]!;
			const most = (best / rather - ALIKE_ALL) * n;
			let far = 0;
			const side = way ? -1 : 1;
			const right = way ? 6 : 4;
			for (let k = 0; k < n && far < most; k++) {
				const o = i * WIDTH + AT[k]!;
				const u = k * WIDTH;
				const d0 = film[o]! - ALIKE[u]!;
				const d1 = film[o + 1]! * side - ALIKE[u + 1]!;
				const d2 = film[o + 2]! * side - ALIKE[u + 2]!;
				const d3 = film[o + 3]! - ALIKE[u + 3]!;
				far += (d0 * d0 + d1 * d1) * NEAR[k]! + d2 * d2 + d3 * d3;
				const steps = STEPS[k]!;
				if (steps > 0) {
					const r = o + right;
					const l = o + 10 - right;
					const e0 = film[r]! - ALIKE[u + 4]!;
					const e1 = film[r + 1]! - ALIKE[u + 5]!;
					const e2 = film[l]! - ALIKE[u + 6]!;
					const e3 = film[l + 1]! - ALIKE[u + 7]!;
					far += (e0 * e0 + e1 * e1 + e2 * e2 + e3 * e3) * steps;
				}
			}
			if (far < most) {
				best = (far / n + ALIKE_ALL) * rather;
				look = i;
				turned = way === 1;
			}
		}
	}
	return { look, turned };
};

// How he was, `at` looks into it: `w` of it more in `out`, PIECE_SAYS numbers -
// of what isn't his arms, `trunk` of it.
export const playPiece = (
	piece: Piece,
	at: number,
	w: number,
	trunk: number,
	out: Float32Array,
) => {
	const { says, scale, left } = menNow();
	const last = left[piece.look]! - 1;
	const x = Math.min(last, Math.max(0, at));
	const i = Math.min(last - 1, Math.floor(x));
	const u = x - i;
	const o1 = (piece.look + i) * PIECE_SAYS;
	const o0 = i > 0 ? o1 - PIECE_SAYS : o1;
	const o2 = o1 + PIECE_SAYS;
	const o3 = i + 2 <= last ? o2 + PIECE_SAYS : o2;
	// (Through the four looks round it, smoothly: no knock at each.)
	const w0 = ((2 - u) * u - 1) * u * 0.5;
	const w1 = ((3 * u - 5) * u * u + 2) * 0.5;
	const w2 = ((4 - 3 * u) * u + 1) * u * 0.5;
	const w3 = (u - 1) * u * u * 0.5;
	for (let k = 0; k < PIECE_SAYS; k++) {
		const j = piece.turned ? OTHER[k]! : k;
		const v =
			says[o0 + j]! * w0 +
			says[o1 + j]! * w1 +
			says[o2 + j]! * w2 +
			says[o3 + j]! * w3;
		out[k] =
			out[k]! +
			v *
				scale[j]! *
				(PIECE_ARMS[k] ? w : trunk) *
				(piece.turned ? SIGN[k]! : 1);
	}
};
