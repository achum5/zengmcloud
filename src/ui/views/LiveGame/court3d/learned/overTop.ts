import { GRAVITY } from "../evaluate.ts";
import { place } from "./passAir.ts";

// THE WAY A PASS GOES: up over the top of a man in its way, off the floor,
// or straight to him - as NBA passes went (see spliceFloor in
// ../floor/inGame.ts, and the director's passTo). Nothing scripted: the
// engine throws where it throws, and each pass then goes each way as often
// as NBA passes that long with a defender that near their way did.
//
// NBA, 21 SportVU games, 2015-16: 8,797 passes 8 ft or longer in live play,
// each from the frame before it was clear of the passer's 3 ft to the catch
// (five steps a frame), nothing counted while still within 2.5 ft of either
// man. By how far the pass went (rows: 8-14 ft, 14-22, 22-28, 28-40, 40 and
// longer) and how near the nearest defender came to THE STRAIGHT WAY from
// the one man's middle to the other's (columns: within 1 ft, 1-2, 2-3, 3-4,
// 4-6, farther), the share thrown over the top (the ball up past 7.5 ft on
// its way - or, by a man within 3 ft of it, over the top of his head
// there): the nearer he was and the longer the pass, the more of them - a
// skip pass across the floor goes up over everybody. But of the ones with a
// man right on that line, half and more did not go over him: they went
// round him (see AROUND).
const LEN = [14, 22, 28, 40] as const;
const NEAR = [1, 2, 3, 4, 6] as const;
const OVER = [
	[0.44, 0.32, 0.3, 0.16, 0.1, 0.04],
	[0.59, 0.51, 0.35, 0.25, 0.09, 0.06],
	[0.84, 0.69, 0.58, 0.39, 0.15, 0.13],
	[0.85, 0.83, 0.72, 0.63, 0.22, 0.24],
	[1, 1, 0.93, 0.82, 0.73, 0.6],
] as const;
// Of those not thrown over the top, the share bounced to him (the ball down
// under 1.5 ft on its way; rows 8-14 ft, 14-22, longer; columns as OVER's):
// under the arms of a man in the way, most of them.
const BOUNCE_LEN = [14, 22] as const;
const BOUNCED = [
	[0.58, 0.5, 0.5, 0.34, 0.24, 0.22],
	[0.75, 0.61, 0.41, 0.25, 0.09, 0.16],
	[0.57, 0.5, 0.26, 0.16, 0.07, 0.17],
] as const;
// AROUND HIM. An NBA passer with a man in front of him does not throw it
// out of the middle of his chest, along the line the man is stood on: he
// reaches the ball out to the open side and lets it go from there. The same
// passes, under his arms' height: with a defender 1-2 ft off the straight
// way and near the passer, the ball left 1.7 ft to the other side of it
// (the median; 3 ft at the 90th percentile) and came in on a line from there
// - with one 4-6 ft off it, 0.4 ft, with nobody near, 0.1. So it went by him
// 2.8-3.2 ft from his middle, off a way straight through him or 1-2 ft from
// it; 2.4% of passes went within 3 ft of a defender at body height.
//
// Ours: out of both hands in front of him, pushed on out of the one hand,
// or let go from out at the end of his arm to that side - as far off his
// middle as the ball is then (ft: see passHands.ts, which picks the hand it
// leaves, however he is turned).
const SIDE_PUSH = 0.9;
export const SIDE_OUT = 1.85;
// (He goes no further round than takes it this far off everybody's middle,
// ft - or as far off as he can.)
export const AROUND_ROOM = 5.5;
// (And with no way round that keeps it this far off everybody's middle, up
// over him it goes: 0.4% of NBA passes went nearer a man at body height.)
export const AROUND_LEAST = 2;
// (Let go this far out in front of him, taken this far out in front of the
// other man, ft: off the straight way by all of it at the one, none of it
// at the other.)
const LET_OUT = 2.6;
const TAKEN_OUT = 1.2;
// How far off the straight way a pass let go `side` ft off it is, `along`
// ft of the `len` from the one man's middle to the other's.
export const offAt = (side: number, along: number, len: number): number =>
	side *
	(1 -
		Math.min(
			1,
			Math.max(0, (along - LET_OUT) / Math.max(1, len - LET_OUT - TAKEN_OUT)),
		));
// Which hand's side he lets it go from, and how far out (ft: his right,
// more than none; his left, less) - the least that has it clear of
// everybody, or the clearest of them. (`nearAt`: how near a defender comes
// to its way, let go that far to the side.)
export const passSide = (
	nearAt: (side: number) => number,
): { side: number; near: number } => {
	let best = { side: 0, near: nearAt(0) };
	for (const out of [SIDE_PUSH, SIDE_OUT]) {
		if (best.near >= AROUND_ROOM) {
			break;
		}
		for (const side of [out, -out]) {
			const near = nearAt(side);
			if (near > best.near) {
				best = { side, near };
			}
		}
	}
	return best;
};
// (Shorter passes than this are flipped on: the odds above are for the
// rest. ft.)
export const OVER_LEAST = 8;
// Not counted while it is still this near either man (ft): in his hands,
// or his reach.
export const OVER_ENDS = 2.5;
// OVER THE TOP, OVER HIM: the ball's bottom clear of the top of his head by
// this much (ft) - not into his hair (see overAir in ../floor/inGame.ts) -
// or it goes by him, not over him (see ../solid.ts).
export const OVER_CLEAR = 0.25;
// And never thrown to go over him with less room than this (ft), skimmed
// over his hair.
export const OVER_ROOM = 0.65;
// HOW FAR OVER HIM: out of the reach of the arm he puts up, not just of his
// hair. The middle of the ball over how high he reaches (ft, see
// standingReach in ../poses.ts; an NBA man's, 8.7) as it goes by him, by how
// far off its way he is (ROOM_OFF, ft: rows), the lowest tenth of them to the
// highest (ROOM_QS) - NBA passes over the top, 11 SportVU games, 1,060 of
// them. A man right under it: 1.5 ft over his hand, 10 ft up - a 24 ft pass
// takes a second for it. One 5 ft off: just under it. Farther than ROOM_FAR,
// nobody it has to get up over.
const ROOM_OFF = [1.5, 2.5, 3.5, 4.5, 5.5] as const;
const ROOM_QS = [0.1, 0.25, 0.5, 0.75, 0.9] as const;
const ROOM = [
	[0.4, 0.9, 1.5, 2.6, 3.4],
	[-0.3, 0.5, 1.1, 1.7, 2.2],
	[-1, -0.5, 0.2, 1, 1.7],
	[-1.3, -0.9, -0.4, 0.2, 0.9],
	[-1.4, -1, -0.5, 0, 0.6],
] as const;
const ROOM_FAR = 6;
// Less of it over a man close to the passer, where it is still on its way up out
// of his hands: 8.3 ft up 3 ft from them, 8.7 at 4.5, 9.2 at 6, 9.6 at 12 and 9.9
// from there on (24 games, 2,148 men gone over). So much (ft) right at his hands,
// and a third of that is left every ROOM_RISE ft.
const ROOM_HANDS = 2.2;
const ROOM_RISE = 8;
// (`off`: how far off its way he is, ft; `u` a roll, 0 to 1; `from`, how far from
// the passer, ft. None: -Infinity.)
export const overRoom = (off: number, u: number, from: number): number => {
	if (off >= ROOM_FAR) {
		return -Infinity;
	}
	const x = place(ROOM_OFF, off);
	const q = place(ROOM_QS, u);
	const at = (row: readonly number[]) =>
		row[q.i]! + (row[q.i + 1]! - row[q.i]!) * q.f;
	return (
		at(ROOM[x.i]!) +
		(at(ROOM[x.i + 1]!) - at(ROOM[x.i]!)) * x.f -
		ROOM_HANDS * Math.exp(-from / ROOM_RISE)
	);
};
// (In the air no longer than this for it, ms, however near the one man or the
// other he is: as long as NBA passes over a man ever were, but for lobs.)
export const OVER_AIR_MOST = 1500;
// How long (ms) a ball has to be in the air to be `lift` ft up over the
// straight line from the hands it leaves to the ones it comes into, `u` of
// the way across (0 to 1): under gravity it rises GRAVITY T^2 u (1 - u) / 2
// over that line in T in the air. (Over him already, or at either end: no
// time at all.)
export const overAirFor = (lift: number, u: number): number =>
	lift > 0 && u > 0 && u < 1
		? Math.sqrt((2 * lift) / (GRAVITY * u * (1 - u))) * 1000
		: 0;
// Off the floor this far along its way (NBA's middle, 0.58-0.64 by length),
// and this far through its time in the air: down to it quicker than it
// comes up off it.
export const BOUNCE_AT = 0.62;
export const BOUNCE_TIME = 0.56;
// NBA bounce passes go across slower: their p95, all lengths (ft a second).
export const BOUNCE_TOP = 29;

const cell = (
	rows: readonly (readonly number[])[],
	lens: readonly number[],
	nears: readonly number[],
	len: number,
	near: number,
): number => {
	const i = lens.findIndex((l) => len < l);
	const j = nears.findIndex((n) => near < n);
	return rows[i < 0 ? lens.length : i]![j < 0 ? nears.length : j]!;
};

// The chance a pass `len` ft long whose straight way goes `near` ft from the
// nearest defender is thrown over the top - or, not, bounced.
export const overOdds = (len: number, near: number): number =>
	cell(OVER, LEN, NEAR, len, near);
export const bounceOdds = (len: number, near: number): number =>
	cell(BOUNCED, BOUNCE_LEN, NEAR, len, near);

export type PassWay = "over" | "bounce" | "straight";

// Which way a pass `len` ft long goes, its straight way `near` ft from the
// nearest defender (`u` a roll, 0-1) - as often as NBA passes went each way.
// But never into a man, however far round him he can let it go (`round` ft
// from the nearest defender then, see passSide): straight to him or off the floor, a ball can go by a
// body no nearer its middle than `body` (ft, across the floor: his
// shoulders, his arms at his sides, the ball's own half) - nearer, up over
// him it goes, however short. (`bounce`: whether it can go off the floor -
// time enough for it, say; `over`, up over the top - time enough to get it
// up over his head and over them. Neither: straight to him it goes, and
// whoever is in its way steps off it - see solid.ts.)
export const passWay = (
	u: number,
	len: number,
	near: number,
	round: number,
	body: number,
	bounce = true,
	canOver = true,
): PassWay => {
	if (round < body || (canOver && len >= OVER_LEAST && round < AROUND_LEAST)) {
		return canOver ? "over" : bounce ? "bounce" : "straight";
	}
	if (len < OVER_LEAST) {
		return "straight";
	}
	const over = canOver ? overOdds(len, near) : 0;
	if (u < over) {
		return "over";
	}
	return bounce && u < over + (1 - over) * bounceOdds(len, near)
		? "bounce"
		: "straight";
};
