// WHO GETS BLOCKED AND WHO IS PASSED IT, BY THE SHOT. The team on the floor sets
// how often (probBlk, probAst); what the shot is, and whose, says how much
// likelier or less likely than that this one is. All of these are on the odds.
//
// Fit to the NBA's play-by-play of 2023-24, all 1,230 games (tools:
// /mnt/project-files/threads/sim-blocks-assists), with as many blocks and
// assists a game as when every shot had the same chance.

type Kind = "atRim" | "lowPost" | "midRange" | "threePointer";

// NBA: 12.5% of the shots at the rim are blocked, 5.2% of the short ones, 1.8%
// from midrange, .9% of threes. (Putbacks have their own, BACK_UP.)
const BLOCKED: Record<Kind, number> = {
	atRim: 2.75,
	lowPost: 1.4,
	midRange: 0.5,
	threePointer: 0.19,
};

// NBA: a pass made 66% of the baskets at the rim, 46% of the other twos and
// 84% of the threes (on log odds, as the next).
const ASSISTED: Record<Kind, number> = {
	atRim: 0.23,
	lowPost: -0.45,
	midRange: -0.45,
	threePointer: 1.35,
};

// How much of a basket is his own doing: a man who can dribble and pass gets
// his own shot, a big man finishes what others make for him.
type Ratings = { dribbling: number; passing: number; shootingAtRim: number };
const isFound = ({ dribbling, passing, shootingAtRim }: Ratings) =>
	3.6 * shootingAtRim - 3.2 * dribbling - 5.1 * passing;

const MOST = 0.98;
export const withOdds = (prob: number, times: number) => {
	const p = Math.min(MOST, Math.max(0, prob));
	const odds = (p / (1 - p)) * times;
	return odds / (1 + odds);
};

export const blockedOdds = (prob: number, type: string) => {
	const times = BLOCKED[type as Kind];
	return times === undefined ? prob : withOdds(prob, times);
};

// Of the five on the floor somebody makes the shots, whatever the level they
// play at: he is measured against the men he is out there with.
export const assistedOdds = (
	prob: number,
	type: Kind,
	shooter: Ratings,
	onCourt: Ratings[],
	// (Its odds next to one from a set: see shotChoice.ts)
	times = 1,
) => {
	let usual = 0;
	for (const p of onCourt) {
		usual += isFound(p) / onCourt.length;
	}
	return withOdds(
		prob,
		times * Math.exp(ASSISTED[type] + isFound(shooter) - usual),
	);
};

// A block is one of the ways to miss. A shot blocked more (or less) often than
// the usual one goes in, and draws a foul, as often as it would have: what is
// left to happen to it once it gets by the shot blocker is made up for.
export const pastTheBlock = (
	{ probMake, probMissAndFoul }: { probMake: number; probMissAndFoul: number },
	usual: number,
	blocked: number,
) => {
	const more = (1 - Math.min(MOST, usual)) / (1 - Math.min(MOST, blocked));
	const before = Math.min(1, Math.max(0, probMake));
	const make = Math.min(MOST, before * more);
	return {
		probMake: make,
		probMissAndFoul: (probMissAndFoul * more * (1 - before)) / (1 - make),
	};
};
