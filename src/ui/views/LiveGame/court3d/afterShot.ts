// DOWN FROM HIS SHOT, AND OFF. An NBA shooter is not stood where he came
// down watching it: he is on his way as his feet are under him. Most give
// ground, backing off from the rim with their eyes on it, 3 ft of it 0.9 s
// on; one from the corner comes up the line; one in at the elbow goes in
// after it now and then; off a make he is away down the floor sooner. By how
// he came down as much as by where: drifting left he goes on left.
//
// Every one of them is a way a real shooter went (SportVU 2015-16, see
// afterShotWays.ts): the ones who came down nearest where he did, going as he
// was, the same come of the shot, and one of those by his own draw. The 1,860
// shots of the 21 games left out of it, feet out from the rim from where he
// came down, 0.2 / 0.6 / 0.9 / 1.6 / 2.5 s on, the 10th, 50th and 90th of a
// hundred: -0.6 / 0.1 / 0.8, -1.2 / 1.1 / 3.2, -1.3 / 2.5 / 5.5, -1.6 / 5.5 /
// 11.2, -2.7 / 9.1 / 19.5. Before, the shooter was the one man of the ten
// nothing but the director had after a shot: stood 0.6 s, then off to his
// next spot, a middle of 0.6 at 0.9 s and 2.1 at 1.6.

import { FINISH_WAY_WORTH, FINISH_WORTH, FINISHES } from "./afterFinishWays.ts";
import {
	DIGITS,
	FROM_WORTH,
	WAY_AT,
	WAY_WORTH,
	WAYS,
} from "./afterShotWays.ts";
import { COURT_H, COURT_W, type Pt } from "./geometry.ts";
import { smoothWay } from "./glass.ts";

// UP AT THE RIM, a dunk, a layup, a tip: the same, of those who came down from
// one of those (see afterFinishWays.ts) - on under the rim and round to get
// back, or a stride and stood after a rebound. In as close as this their places
// are told by feet out and to the side, not by how far round the rim. (Till
// this he was pulled up where he landed and sent after his next spot: .7 s
// after a dunk at 2.6 ft/s, NBA 4.)
export const AFTER_SHOT_FROM = 8;
// What came of it: in, off the rim to his own team, or to theirs.
export type CameOf = 0 | 1 | 2;
// (How far apart two landings are: this many feet out, degrees round, and
// ft/s, out and round, count the same.)
const LIKE = [3, 14, 2, 2] as const;
const FINISH_LIKE = [1.5, 1.5, 2.5, 2.5] as const;
// (One of this many nearest is his.)
const NEAREST = 6;
// (He comes down going a little otherwise than the man whose way it was: on
// as he was, gone over this long, s.)
const COAST = 0.25;
// (A man of theirs or his in the way of it: this near him, ft, in the first
// of it, ms - somebody else's way then, if one is clear.)
const CLEAR = 2.4;
const CLEAR_TILL = 900;
// (Kept this far inside the lines, ft - or where he came down, if nearer.)
const IN = 1;
// (Over a sideline he may step: 1 shooter in 5 from the corner did, this far
// at the 90th of a hundred, ft.)
const OVER_SIDE = 1;
// (Come down from a finish, over the baseline too.)
const OVER_BASE = 1;
export const AFTER_SHOT_TILL = WAY_AT.at(-1)!;

const HEAD = FROM_WORTH.length;
const LONG = HEAD + WAY_AT.length * 2;
const MID = (DIGITS.length - 1) / 2;
// (Read once, as it is first asked for: a man a row, whole numbers.)
const read = new Map<string, Int8Array>();
const waysIn = (s: string): Int8Array => {
	let w = read.get(s);
	if (!w) {
		w = new Int8Array(s.length);
		for (let i = 0; i < s.length; i++) {
			w[i] = DIGITS.indexOf(s[i]!) - MID;
		}
		read.set(s, w);
	}
	return w;
};

// Where he goes from as he is down (ms `down`) at P, going V (ft/s), the rim
// at H, by his draw `u` (0 to 1) - round whoever is about (`others`: where
// each is that long after he is down).
export const afterShotWay = (
	o: CameOf,
	P: Pt,
	V: Pt,
	H: Pt,
	down: number,
	u: number,
	others: readonly ((t: number) => Pt)[] = [],
	// (From a finish at the rim.)
	finish = false,
): ((t: number) => Pt) => {
	// (Out from the rim to half court is the middle: out from it, and round it
	// away from the middle.)
	const s = H.x > COURT_W / 2 ? -1 : 1;
	const d = Math.max(1e-6, Math.hypot(P.x - H.x, P.y - H.y));
	const out = finish
		? { x: s, y: 0 }
		: { x: (P.x - H.x) / d, y: (P.y - H.y) / d };
	const side = P.y >= H.y ? 1 : -1;
	const round = { x: -out.y * side * s, y: out.x * side * s };
	const from = [
		...(finish
			? [(P.x - H.x) * s, Math.abs(P.y - H.y)]
			: [
					d,
					(Math.atan2(Math.abs(P.y - H.y), (P.x - H.x) * s) * 180) / Math.PI,
				]),
		V.x * out.x + V.y * out.y,
		V.x * round.x + V.y * round.y,
	];
	const W = waysIn((finish ? FINISHES : WAYS)[o]);
	const fromWorth = finish ? FINISH_WORTH : FROM_WORTH;
	const wayWorth = finish ? FINISH_WAY_WORTH : WAY_WORTH;
	const like = finish ? FINISH_LIKE : LIKE;
	const near: { i: number; off: number }[] = [];
	for (let i = 0; i < W.length; i += LONG) {
		let off = 0;
		for (let k = 0; k < HEAD; k++) {
			const v = (W[i + k]! + (k < 2 && !finish ? MID : 0)) * fromWorth[k]!;
			off += ((v - from[k]!) / like[k]!) ** 2;
		}
		if (near.length < NEAREST || off < near.at(-1)!.off) {
			let j = near.length;
			while (j > 0 && near[j - 1]!.off > off) {
				j -= 1;
			}
			near.splice(j, 0, { i, off });
			near.length = Math.min(near.length, NEAREST);
		}
	}
	const ts = [down, ...WAY_AT.map((t) => down + t)];
	const inX = finish ? -OVER_BASE : Math.min(IN, P.x, COURT_W - P.x);
	const inY = -OVER_SIDE;
	const wayOf = (i: number) => {
		const v0 = (W[i + 2]! * fromWorth[2] - from[2]!) * -1;
		const w0 = (W[i + 3]! * fromWorth[3] - from[3]!) * -1;
		const at = [P];
		for (let j = 0; j < WAY_AT.length; j++) {
			const on = COAST * (1 - Math.exp(-WAY_AT[j]! / 1000 / COAST));
			const a = W[i + HEAD + j * 2]! * wayWorth[j]! + v0 * on;
			const b = W[i + HEAD + j * 2 + 1]! * wayWorth[j]! + w0 * on;
			at.push({
				x: Math.min(
					COURT_W - inX,
					Math.max(inX, P.x + out.x * a + round.x * b),
				),
				y: Math.min(
					COURT_H - inY,
					Math.max(inY, P.y + out.y * a + round.y * b),
				),
			});
		}
		return smoothWay(ts, at, V, true);
	};
	const mine = Math.min(near.length - 1, Math.floor(u * near.length));
	let first: ((t: number) => Pt) | undefined;
	for (let n = 0; n < near.length; n++) {
		const way = wayOf(near[(mine + n) % near.length]!.i);
		first ??= way;
		let clear = true;
		for (let t = 150; t <= CLEAR_TILL && clear; t += 150) {
			const q = way(down + t);
			clear = others.every((at) => {
				const p = at(down + t);
				const now = Math.hypot(p.x - q.x, p.y - q.y);
				const was = at(down);
				// (One he came down right beside: no nearer him than that.)
				return (
					now >= Math.min(CLEAR, Math.hypot(was.x - P.x, was.y - P.y) - 0.1)
				);
			});
		}
		if (clear) {
			return way;
		}
	}
	return first!;
};
