import { GRAVITY } from "../evaluate.ts";

// THE WAY A PASS GOES: up over the top of a man in its way, off the floor,
// or straight to him - as NBA passes went (see spliceFloor in
// ../floor/inGame.ts, and the director's passTo). Nothing scripted: the
// engine throws where it throws, and each pass then goes each way as often
// as NBA passes that long with a defender that near their way did.
//
// NBA, 21 SportVU games, 2015-16: 9,320 passes 8 ft or longer in live play,
// each from the frame before it was clear of the passer's 3 ft to the catch
// (five steps a frame), the ball not counted while still within 2.5 ft of
// either man. By how far the pass went (rows: 8-14 ft, 14-22, 22-28, 28-40,
// 40 and longer) and how near the nearest defender came to its way
// (columns: within 1 ft, 1-2, 2-3, 3-4, 4-6, farther), the share thrown over
// the top (the ball up past 7.5 ft on its way): a man in the way, nearly all
// of them; and the longer the pass, the more of them - a skip pass across
// the floor goes up over everybody. Most of the near ones went by the
// passer's own man, 4.9 ft out from him (the median), the ball 8.1 ft up
// there; at body height (3 to 6.5 ft) 97.5% of NBA passes came no nearer a
// defender than 3 ft.
const LEN = [14, 22, 28, 40] as const;
const NEAR = [1, 2, 3, 4, 6] as const;
const OVER = [
	[0.83, 0.68, 0.29, 0.13, 0.06, 0.02],
	[0.79, 0.77, 0.49, 0.25, 0.12, 0.05],
	[0.94, 0.78, 0.58, 0.37, 0.2, 0.11],
	[0.98, 0.9, 0.69, 0.6, 0.32, 0.23],
	[1, 1, 0.94, 0.84, 0.61, 0.41],
] as const;
// Of those not thrown over the top, the share bounced to him (the ball down
// under 1.5 ft on its way; rows 8-14 ft, 14-22, longer; columns within 2
// ft, 2-3, 3-4, 4-6, farther): short ones, and ones with a man a few feet
// off their way, most - 2,000 of the 9,320 in all. (Within 2 ft, all
// lengths together: 39 passes.)
const BOUNCE_LEN = [14, 22] as const;
const BOUNCE_NEAR = [2, 3, 4, 6] as const;
const BOUNCED = [
	[0.3, 0.59, 0.55, 0.34, 0.34],
	[0.3, 0.53, 0.41, 0.2, 0.16],
	[0.3, 0.35, 0.29, 0.12, 0.17],
] as const;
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

// The chance a pass `len` ft long whose way goes `near` ft from the nearest
// defender is thrown over the top - or, not, bounced.
export const overOdds = (len: number, near: number): number =>
	cell(OVER, LEN, NEAR, len, near);
export const bounceOdds = (len: number, near: number): number =>
	cell(BOUNCED, BOUNCE_LEN, BOUNCE_NEAR, len, near);

export type PassWay = "over" | "bounce" | "straight";

// Which way a pass `len` ft long goes, its way `near` ft from the nearest
// defender (`u` a roll, 0-1) - as often as NBA passes went each way. But
// never into a man: straight to him or off the floor, a ball can go by a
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
	body: number,
	bounce = true,
	canOver = true,
): PassWay => {
	if (near < body) {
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
