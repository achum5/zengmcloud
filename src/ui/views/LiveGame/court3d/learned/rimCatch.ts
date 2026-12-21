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
export const rimCatchRank = (u: number): number => rankFrom(CATCH_RANK, u);
const rankFrom = (tab: number[], u: number): number => {
	const f = Math.min(1, Math.max(0, u)) * (tab.length - 1);
	const k = Math.min(tab.length - 2, Math.floor(f));
	return tab[k]! + (tab[k + 1]! - tab[k]!) * (f - k);
};

// HIS OWN TOUCH'S CATCH (ownTouch.ts): a man to shoot at the rim with no
// pass credited, caught that long before it, as far out as NBA ones were
// (SportVU 2015-16, 60 games: 393 such shots from under 4 ft, the last
// catch in the live half court off a mate's pass; 21 held out, 139, within
// 0.8 of each twentieth). Places as CATCH_RANK's - under 0 nearer the spot
// than the nearest twentieth of NBA men that long before, as a share of
// it (engine.ts rankOf). Ours, not asked where: a man caught 4 ft from the
// rim 4.8 s before his dunk (NBA's nearest twentieth then 10 ft), his way
// in keeping him no nearer than that took him out 25 ft and back.
// prettier-ignore
const OWN_CATCH_RANK: number[] = [
	-0.65, -0.05, 0.49, 1.34, 2.06, 2.82, 3.38, 4.26, 5.38, 6.26, 7.33, 7.87,
	8.45, 9.38, 10.14, 11.46, 12.83, 13.76, 15.2, 16.88, 18,
];

export const ownCatchRank = (u: number): number => rankFrom(OWN_CATCH_RANK, u);

// (How hard: the planner's spots drawn for the catch (catchDraws), the one
// kept as likely as each is and as near his drawn place - not so hard that
// he drifts out to it: with more, more of ours went away from the rim as it
// came to them than NBA men did.)
export const RIM_CATCH_W = 0.1;
