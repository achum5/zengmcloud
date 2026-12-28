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

// HIS OWN TOUCH'S CATCH (ownTouch.ts): a man to shoot from in the lane with no
// pass credited, caught that long before it, as far from where he shoots as
// NBA men rated as he is were - whoever he is, more often than not; now and
// then one of his size comes from far out, as theirs do. (81 SportVU games of
// 2015-16, each man with his BBGM ratings that season: 1,785 such shots, at the
// rim and out to 14 ft, off a mate's pass and with nobody backed down. The root
// of how far, by the log of how long; 71% of it told, height far and away the
// most of what his ratings say: a man rated 75 is 10 ft off with 2 s left, one
// rated 30 is 18.) One table for everybody gave a center a guard's catch, 20 ft
// and more out, and he came flying down the lane on the dribble.
const OWN_FAR = {
	at: 3.17,
	left: [1.45, -0.21],
	// (Shot from past the rim's 4 ft: less of a way there.)
	past: [-0.23, -0.09],
	made: 0.06,
	hgt: -0.025,
	drb: 0.003,
	sd: 0.72,
};
// (How far off that, sd: each twentieth.)
// prettier-ignore
const OWN_OFF: number[] = [
	-2.3, -1.76, -1.26, -0.99, -0.8, -0.66, -0.54, -0.41, -0.25, -0.1, 0.05,
	0.18, 0.31, 0.43, 0.55, 0.68, 0.82, 0.99, 1.18, 1.51, 2.1,
];
// (What of him it goes by - an ordinary man, if nobody says.)
export type OwnRated = { hgt: number; drb: number };
const ORDINARY: OwnRated = { hgt: 50, drb: 50 };

// ft from where he shoots it, `left` s before he does (u: 0..1, his draw).
export const ownCatchFar = (
	left: number,
	atRim: boolean,
	made: boolean,
	u: number,
	who: OwnRated = ORDINARY,
): number => {
	const l = Math.log(Math.max(0.2, left));
	const root =
		OWN_FAR.at +
		(OWN_FAR.left[0]! + OWN_FAR.left[1]! * l) * l +
		(atRim ? 0 : OWN_FAR.past[0]! + OWN_FAR.past[1]! * l) +
		(made ? OWN_FAR.made : 0) +
		OWN_FAR.hgt * (who.hgt - 50) +
		OWN_FAR.drb * (who.drb - 50) +
		OWN_FAR.sd * rankFrom(OWN_OFF, u);
	return root <= 0 ? 0 : root * root;
};

// AND HOW LONG HE HAS IT, by the same: the rate he lets it go, over what his
// mates' and his own ratings make it already (patience.ts). A big man goes up
// with it soon, a man who can put it on the floor works.
export const ownRate = (who: OwnRated = ORDINARY): number =>
	Math.exp(0.01 * (who.hgt - 50) - 0.006 * (who.drb - 50));

// (How hard: the planner's spots drawn for the catch (catchDraws), the one
// kept as likely as each is and as near his drawn place - not so hard that
// he drifts out to it: with more, more of ours went away from the rim as it
// came to them than NBA men did.)
export const RIM_CATCH_W = 0.1;
