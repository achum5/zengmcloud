// THE RIM SHOOTER'S CATCH: where a man about to shoot at the rim takes his
// last pass, as far out from where he shoots for the time he has left
// after it as NBA ones were (SportVU 2015-16, 75 training games: 743 shots
// from under 4 ft off a mate's pass). Each catch's place among NBA men
// with the ball that long before such a shot (engine.ts driveQ, 0 the
// nearest twentieth .. 18 the farthest), at each twentieth of the NBA
// catches (as the tracking first has the ball in his hands, 0.2 s before
// the holder flag). Ours took theirs at a place 4.5 (NBA 6.9) - at 1.2-2 s
// to go 9 ft out, NBA 13 - pulled up to catch it (5.7 ft a second, NBA 9)
// and walked the rest in.
// prettier-ignore
const CATCH_RANK: number[] = [
	0, 0.02, 0.65, 1.4, 2.16, 2.86, 3.66, 4.35, 5.18, 6.02, 6.86, 7.61, 8.27,
	9.07, 9.85, 10.76, 11.75, 13.63, 15.17, 16.66, 18,
];

// His place among them, drawn (u: 0..1).
export const rimCatchRank = (u: number): number => {
	const f = Math.min(1, Math.max(0, u)) * (CATCH_RANK.length - 1);
	const k = Math.min(CATCH_RANK.length - 2, Math.floor(f));
	return CATCH_RANK[k]! + (CATCH_RANK[k + 1]! - CATCH_RANK[k]!) * (f - k);
};

// (How hard: the planner's spots drawn for the catch (catchDraws), the one
// kept as likely as each is and as near his drawn place - not so hard that
// he drifts out to it: with more, more of ours went away from the rim as it
// came to them than NBA men did.)
export const RIM_CATCH_W = 0.1;
