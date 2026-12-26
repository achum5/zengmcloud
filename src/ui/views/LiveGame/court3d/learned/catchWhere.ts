import { pow } from "../sameMath.ts";

// WHERE A PASS IS CAUGHT. The planner has who catches it next, when and
// where, a spread of a few round patches for the last of them. Fitted so, it
// runs together what NBA men keep apart: out at the arc, where they stand,
// and in by the rim, where a man who won't shoot it is hardly ever thrown it.
// Asked about 27,562 touches of the set half court (81 SportVU games, none of
// them the planner's own), each team with a style of its own as in the game
// (SYS_LEAN in systems.ts: as different as NBA teams, which made for 1.4 times
// as many in there again), it had a man who was not to shoot it catch the next
// pass inside 8 ft 2.3 times as often as he did, at 8 to 12 ft 1.75, out at 24
// to 28 ft 0.86. With 6 s and more left, when most passes go to him, ours went
// in by the rim so: caught inside 12 ft and passed on 10 times in 100 trips,
// NBA 3.4 (with this 6.7; most of the rest from there being more of our men
// in there, above all after an offensive board). Fit it again when the planner
// or the styles change.
//
// Fitted again to what comes of it: that he can be there by then (below), that
// the others leave him the room (clearOut.ts), that the way to him is open
// (LANE_WAIT) and the rest came after it, each taking most from the passes in
// by the rim, so that from the very touches NBA men had (4,036, 21 games) ours
// went in to a mate inside 16 ft 1.9 times in 100, theirs 4.7. A pass in and
// back out sets up one NBA three in eight: ours had half as many. So counted
// from each touch to the next catch, played on by the engine: 3.8 now.
//
// So each place is as likely as the planner has it times how much likelier
// NBA ones were, by how far from the rim - and each man as likely as his
// places are, all told: a pass in to a man on the block goes to another
// instead, or to him further out. (The shooter's catches have their own: see
// rimCatch.ts and shotCatch.ts.)

// Every 4 ft from 2 ft out, the last from 38 ft on: how much each place is to
// count for the planner's catches to come out as theirs, against the shooter's
// and the man keeping it, all taken together.
const WHERE = [1.3, 1.25, 1.15, 1.6, 1.35, 0.9, 1.15, 0.64, 0.6, 0.13];

// How much likelier than the planner has it, caught r ft from the rim.
export const caughtAtOdds = (r: number): number => {
	const top = WHERE.length - 1;
	const u = Math.max(0, Math.min(top, (r - 2) / 4));
	const b = Math.min(top - 1, Math.floor(u));
	return WHERE[b]! + (WHERE[b + 1]! - WHERE[b]!) * (u - b);
};

// WHERE HE CAN BE BY THEN. The planner's patches spread past it: a second on,
// one of its places in 40 is over 12 ft from where he would be going on as he
// is, NBA ones 1 in 180; at 0.6 s, one in 11 past 6 ft (NBA 1 in 160). He was
// thrown it on his way there instead, wherever that was. So each place is as
// likely as NBA men were that far off their way so many tenths on (16,680 of
// their catches; 0.08 a catch likelier for it, in the games held out too): its
// log odds, all but 0 up to REACH ft times the seconds to this power.
const REACH = 9.75;
const REACH_ON = 1.55;
const REACH_SOFT = 0.11;
export const reachLog = (off: number, tenths: number): number => {
	const u = off / (REACH * pow(Math.max(1, tenths) / 10, REACH_ON));
	return -Math.log(1 + Math.exp(Math.min(700, (u - 1) / REACH_SOFT)));
};

// Caught over the planner's, over all the places it has for one man's catch:
// `lw`, `mu`, `ls` its patches (nets.ts plannerWhere), from where he is,
// (x, y); `at` how likely one is.
// (Each patch by four places round its middle, as far out as it spreads: no
// random draw.)
const ROUND = Math.SQRT2;
export const caughtOdds = (
	w: { lw: Float32Array; mu: Float32Array; ls: Float32Array },
	x: number,
	y: number,
	at: (x: number, y: number) => number,
): number => {
	let most = -Infinity;
	for (const l of w.lw) {
		most = Math.max(most, l);
	}
	let all = 0;
	let sum = 0;
	for (let c = 0; c < w.lw.length; c++) {
		const e = Math.exp(w.lw[c]! - most);
		const mx = x + w.mu[2 * c]! * 10;
		const my = y + w.mu[2 * c + 1]! * 10;
		const sx = Math.exp(w.ls[2 * c]!) * 10 * ROUND;
		const sy = Math.exp(w.ls[2 * c + 1]!) * 10 * ROUND;
		all += e;
		sum +=
			(e / 4) *
			(at(mx + sx, my) + at(mx - sx, my) + at(mx, my + sy) + at(mx, my - sy));
	}
	return sum / all;
};
