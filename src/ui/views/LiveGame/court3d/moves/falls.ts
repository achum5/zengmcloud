// LOSING HIS FEET, FROM GAME FILM. How an NBA man goes off balance, goes
// down and gets back up, lifted off broadcast film a frame at a time (see
// fallBake.ts, falls.data.ts): rocked back on his heels, his arms thrown up,
// his hands going down behind him, onto his seat; sat there on one hand;
// over that hand onto his feet, low, and away. And a man pitched forward
// onto his hands, up out of it into his stance. And, from recorded movement
// (Carnegie Mellon University's motion capture library, mocap.cs.cmu.edu), a
// man flat out through the air, sliding on his chest, and up off it, or over
// onto his back and sat up. And, off film again, one up off a run and down
// into the front row's laps; pulled up out of them by a teammate, and one who
// pulls up over them, his hands down onto them (recorded, both). Each frame the pose, how far
// round he is turned, how far he has gone over the floor and how far up off
// his feet he is - his hands, his seat and his feet on the floor where the
// filmed man's were, and staying there.
//
// What happens to one of our men is a stretch of that film (a Take), from
// where he loses it to where he is on his feet again: which, and when, is
// what beat him's to say (see balance.ts). Either way round: over his right
// hand, or his left.

import { type Pose, skeleton } from "../poses.ts";
import { FALLS } from "./falls.data.ts";
import { FIT, poseFrom, TYPICAL } from "./fit.ts";

// A filmed man's: its frames a second, which frames there is a pose for,
// and what is in each - the pose's angles (fit.ts FIT), then how far round
// he is (radians, round to his right), how far out in front of where he
// began he is and how far to his left of it, how far up off his feet (feet,
// a typical man's), and how he is turned over onto the floor (poses.ts
// Pose.layF, layS, layU).
export type Fall = {
	name: string;
	fps: number;
	at: number[];
	rows: Float32Array;
};
const LAY = ["layF", "layS", "layU"] as const;
export const FALL_PER = FIT.length + 4 + LAY.length;
const FINE = new Set<string>(["wideN", "wideF", "toeN", "toeF"]);
const SCALES = [
	...FIT.map((k) => (FINE.has(k) ? 1000 : 10)),
	1000,
	1000,
	1000,
	1000,
	...LAY.map(() => 10),
];
// (A row's pose.)
export const poseOfRow = (row: Float32Array): Pose => {
	const q = poseFrom(Array.from(row.subarray(0, FIT.length)));
	LAY.forEach((k, i) => {
		q[k] = row[FIT.length + 4 + i]!;
	});
	return q;
};
// (Kept in the game's code: each pose's numbers as whole ones - angles to a
// tenth of a degree, the rest to a thousandth - two bytes each.)
export const packFall = (f: Fall) => {
	let s = "";
	f.rows.forEach((v, i) => {
		const q = Math.round(v * SCALES[i % FALL_PER]!) & 0xffff;
		s += String.fromCharCode(q & 255, q >> 8);
	});
	return { name: f.name, fps: f.fps, at: f.at, rows: btoa(s) };
};
const unpacked = new Map<string, Fall>();
export const fallNamed = (name: string): Fall => {
	let f = unpacked.get(name);
	if (!f) {
		const kept = FALLS.find((k) => k.name === name)!;
		const s = atob(kept.rows);
		const rows = new Float32Array(s.length / 2);
		for (let i = 0; i < rows.length; i++) {
			const q = s.charCodeAt(2 * i) | (s.charCodeAt(2 * i + 1) << 8);
			rows[i] = ((q << 16) >> 16) / SCALES[i % FALL_PER]!;
		}
		f = { ...kept, rows };
		unpacked.set(name, f);
	}
	return f;
};

// WHAT CAN HAPPEN TO HIM. Which film, and when (ms) he is at which of its
// frames: straight between. `rest`: this long into it he can stay as he is
// a while longer (sat on the floor, looking on). `free`: his hands off the
// floor again, he can turn on his feet to where he goes next.
export const TAKES = {
	// Down on his seat, over his hand and up.
	down: {
		film: "down",
		clock: [
			[0, 5],
			[1835, 60],
		],
		rest: 760,
		free: 1400,
	},
	// His feet gone out to the side of him: down onto the one hand, off it
	// and away.
	hand: {
		film: "down",
		clock: [
			[0, 40.5],
			[230, 43],
			[800, 60],
		],
		free: 470,
	},
	// Pitched forward onto his hands, and up.
	hands: {
		film: "touch",
		clock: [
			[0, 7],
			[220, 10],
			[1080, 38],
		],
		free: 650,
	},
	// Back on his heels, his arms thrown up, and caught.
	rock: {
		film: "down",
		clock: [
			[0, 5],
			[200, 7.3],
			[290, 7.1],
			[540, 5.3],
		],
		free: 230,
	},
	// Knocked back and still on his feet: held back there, his arms out, as
	// they step back under him, and up over them as he has them there. (His
	// legs are his own steps': see balance.ts.)
	reel: {
		film: "down",
		clock: [
			[0, 5.8],
			[200, 6.3],
			[600, 5.2],
		],
		free: 0,
	},
	// Off his feet on purpose, for a ball on the floor he can't get to on
	// them: low off a stride and out flat, his hands out for it, down onto
	// his chest and along the floor; his hands under him, a knee, and up.
	dive: {
		film: "dive",
		clock: [
			[0, 0],
			[2240, 67],
		],
		rest: 900,
		free: 1700,
	},
	// And out over the line after one: down onto his chest, over his
	// shoulder as he slides, and sat there on the floor, facing back the way
	// he came; up off his seat.
	over: {
		film: "over",
		clock: [
			[0, 0],
			[4003, 120],
		],
		rest: 2300,
		free: 3000,
	},
	// Hit in the chest: his arms thrown up, his feet gone from under him, onto
	// his seat and right over onto his back, his legs up in the air after him,
	// along the floor; sat up, and up over one hand.
	flat: {
		film: "flat",
		clock: [
			[0, 0],
			[600, 16],
			[900, 23],
			[1400, 38],
			[2000, 66],
			[3200, 114],
		],
		rest: 2000,
		free: 2500,
	},
	// Up off one foot after a ball on its way into the seats, down among the
	// people sat there, round on that foot as they give, and back into their
	// laps, his feet up; sat there; and pulled up out of it by the hand.
	laps: {
		film: "laps",
		clock: [
			[0, 0],
			[3240, 97],
		],
		rest: 1540,
		free: 3000,
	},
	// (The teammate who pulls him up: the two of them recorded together.)
	pulls: {
		film: "pulls",
		clock: [
			[0, 0],
			[1670, 50],
		],
		free: 1300,
	},
	// Stopping as hard as he can and it isn't enough: in among the front row
	// on his feet, bent over them, his hands out onto them; and pushed off up
	// again.
	row: {
		film: "row",
		clock: [
			[0, 0],
			[1770, 53],
		],
		free: 1300,
	},
} as const satisfies Record<
	string,
	{
		film: string;
		clock: readonly (readonly [number, number])[];
		rest?: number;
		free: number;
	}
>;
export type TakeName = keyof typeof TAKES;
// One man's going: which, the way he faced as it began (radians), how much
// further round than the filmed man he is thrown as he goes (radians, to
// his right), and how long he stays as he is on the floor, over how long
// the filmed man did. (`ms`: all of it taken over this long instead. `till`:
// only this much of it (ms), whatever is laid next having him from there.)
export type Fell = {
	take: TakeName;
	yaw: number;
	round?: number;
	rest?: number;
	ms?: number;
	till?: number;
};

export const fellMs = ({ take, rest = 0, ms, till }: Fell): number =>
	till ?? ms ?? TAKES[take].clock.at(-1)![0] + rest;
export const freeMs = ({ take, rest = 0 }: Fell): number =>
	TAKES[take].free + rest;
// (The film's frame `ms` into it.)
const frameAt = (fell: Fell, into: number): number => {
	const { take, rest = 0 } = fell;
	const ms =
		fell.ms === undefined
			? into
			: (into * TAKES[take].clock.at(-1)![0]) / fell.ms;
	const t: { clock: readonly (readonly [number, number])[]; rest?: number } =
		TAKES[take];
	const from = t.rest ?? Infinity;
	// (Nearly still, not stopped dead, for as long as he stays.)
	const REST_MS = 100;
	const m =
		ms <= from
			? ms
			: ms < from + REST_MS + rest
				? from + ((ms - from) * REST_MS) / (REST_MS + rest)
				: ms - rest;
	const k = t.clock;
	for (let i = 1; i < k.length; i++) {
		const [m1, f1] = k[i]!;
		if (m <= m1) {
			const [m0, f0] = k[i - 1]!;
			return f0 + ((f1 - f0) * Math.max(0, m - m0)) / (m1 - m0);
		}
	}
	return k.at(-1)![1];
};
const lay = new Float32Array(FALL_PER);
const rowAt = (f: Fall, frame: number): Float32Array => {
	const { at, rows } = f;
	let k = 1;
	while (k < at.length - 1 && at[k]! < frame) {
		k++;
	}
	const w = Math.min(
		1,
		Math.max(0, (frame - at[k - 1]!) / (at[k]! - at[k - 1]!)),
	);
	for (let i = 0; i < FALL_PER; i++) {
		const a = rows[(k - 1) * FALL_PER + i]!;
		lay[i] = a + (rows[k * FALL_PER + i]! - a) * w;
	}
	return lay;
};
// WHERE HE IS `ms` into it, from where he was as it began and the way he
// faced then: out in front, to his left (feet, a typical man's), how far
// round to his right (radians), and how far up off his feet.
export type Gone = { f: number; s: number; turn: number; up: number };
export const goneAt = (
	fell: Fell,
	ms: number,
	left: boolean,
	out: Gone = { f: 0, s: 0, turn: 0, up: 0 },
): Gone => {
	const film = fallNamed(TAKES[fell.take].film);
	const n = FIT.length;
	let r = rowAt(film, frameAt(fell, 0));
	const [t0, f0, s0] = [r[n]!, r[n + 1]!, r[n + 2]!];
	r = rowAt(film, frameAt(fell, ms));
	const c = Math.cos(t0);
	const s = Math.sin(t0);
	const df = r[n + 1]! - f0;
	const ds = r[n + 2]! - s0;
	// (In the way he faced then: turned `t0` round to his right from the
	// film's.)
	out.f = df * c - ds * s;
	out.s = (df * s + ds * c) * (left ? -1 : 1);
	out.turn = (r[n]! - t0) * (left ? -1 : 1);
	out.up = r[n + 3]!;
	return out;
};
// HOW MUCH FLOOR HE TAKES UP `ms` into it: from his hips, each hand and
// foot and his head - how far in front of him, and to his right, the way he
// is turned by then (feet, a typical man's).
export const spreadAt = (
	fell: Fell,
	ms: number,
	left: boolean,
): { f: number; r: number }[] => {
	const film = fallNamed(TAKES[fell.take].film);
	const row = rowAt(film, frameAt(fell, ms));
	const sk = skeleton(TYPICAL, poseOfRow(row));
	return [sk.armR.end, sk.armL.end, sk.legR.end, sk.legL.end, sk.head].map(
		(p) => ({ f: p.f, r: left ? p.s : -p.s }),
	);
};
// And how high off the floor his hips are then (feet, a typical man's).
export const hipsAt = (fell: Fell, ms: number): number => {
	const film = fallNamed(TAKES[fell.take].film);
	const row = rowAt(film, frameAt(fell, ms));
	const up = row[FIT.length + 3]!;
	return up + skeleton(TYPICAL, poseOfRow(row)).pelvis.u;
};
// HIS POSES THROUGH IT, as an act's own keys are: each at its fraction of
// it.
const KEY_MS = 34;
export const fellKeys = (fell: Fell): [number, Pose][] => {
	const film = fallNamed(TAKES[fell.take].film);
	const ms = fellMs(fell);
	const n = Math.ceil(ms / KEY_MS);
	return Array.from({ length: n + 1 }, (_, k) => [
		k / n,
		poseOfRow(rowAt(film, frameAt(fell, (k / n) * ms))),
	]);
};
