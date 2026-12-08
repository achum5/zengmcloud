import type { Recruit } from "../../../common/collegeTypes.ts";

// (A player on a board.)
type Player = { value: number; recruit?: Recruit };

// HOW A COMPUTER SCHOOL RECRUITS (Alex, 2026-12-08: "they should not be
// giving scholarships to worse players that will prevent them from getting
// better players ... maximizing their opportunity to be good just like how
// irl coaches/programs do").
//
// A player commits to the school he likes best that will take him. A coached
// school takes whoever it has offered while it has scholarships left; a
// computer school decides as a staff would, from its board: everyone it's
// after who hasn't decided yet, best first (BBGM's player value, what the
// pros' front offices go by), each with his chance of picking it (his
// interest in it against the others after him, as the Recruiting page's odds).
//
// - It takes a player if its open spots cover him and the better players
//   it's still likely to land: it holds a spot for a better target while
//   it's likely to get him, and stops holding as targets go elsewhere.
// - Full, it drops its weakest commit for a clearly better player who wants
//   to come (a verbal commit isn't a signed one), but not in the last week,
//   when he'd have no time to find another school.
// - In the transfer portal, full with no commit to drop, it releases the
//   weakest player on its roster for next season into the portal for a
//   transfer who's a big upgrade on him (Alex's card 2026-12-08: as real
//   programs turn their rosters over), at most RELEASES_PER_PORTAL a spring
//   and not in the portal's last round. Never a high school signee.

// A target counts as better than the player in front of it only by this much
// value: close calls aren't worth an empty scholarship.
export const HOLD_GAP = 2;
// How sure it is it'll land the better targets before it stops holding:
// the expected number of them may run this much over its spots left.
export const HOLD_SLACK = 0.25;
// How much better than its weakest commit a player has to be for it to drop
// that commit for him.
export const DROP_GAP = 5;
// How much better than the player it releases a transfer has to be, and
// how many it releases at most in a spring.
export const RELEASE_GAP = 8;
export const RELEASES_PER_PORTAL = 2;
// Interest points per factor e of odds (recruitingBoard.ts ODDS_SPREAD).
export const LAND_SPREAD = 4;

export type CpuBoardView<P extends Player = Player> = {
	// What the school thinks he's worth.
	worth: (p: P) => number;
	// His chance of picking it, if it takes him.
	land: (p: P, sid: number) => number;
	// Scholarships it has for this class (or the portal).
	openOf: (sid: number) => number;
	// Its commits so far.
	commitsOf: (sid: number) => P[];
	// Everyone it's after who hasn't decided yet.
	boardOf: (sid: number) => P[];
	// The portal: players on its roster for next season it could release,
	// and how many more it may.
	rosterOf?: (sid: number) => P[];
	releasesLeft?: (sid: number) => number;
};

export type CpuTake<P extends Player = Player> =
	| { ok: false }
	| { ok: true; drop?: P; release?: P };

export const cpuTakes = <P extends Player>(
	view: CpuBoardView<P>,
	p: P,
	sid: number,
	lastWeek: boolean,
): CpuTake<P> => {
	const worth = view.worth(p);
	const mine = view.commitsOf(sid).filter((q) => q !== p);
	let slots = view.openOf(sid) - mine.length;
	let drop: P | undefined;
	let release: P | undefined;
	const weakestOf = (list: P[]) =>
		list.length === 0
			? undefined
			: list.reduce((a, b) => (view.worth(b) < view.worth(a) ? b : a));
	if (slots < 1) {
		if (lastWeek) {
			return { ok: false };
		}
		const weakest = weakestOf(mine);
		const onRoster =
			(view.releasesLeft?.(sid) ?? 0) > 0
				? weakestOf(view.rosterOf?.(sid) ?? [])
				: undefined;
		if (weakest && worth >= view.worth(weakest) + DROP_GAP) {
			drop = weakest;
		} else if (onRoster && worth >= view.worth(onRoster) + RELEASE_GAP) {
			release = onRoster;
		} else {
			return { ok: false };
		}
		slots = 1;
	}
	if (!lastWeek) {
		let better = 0;
		for (const q of view.boardOf(sid)) {
			if (q !== p && view.worth(q) >= worth + HOLD_GAP) {
				better += view.land(q, sid);
			}
		}
		if (better > slots - 1 + HOLD_SLACK) {
			return { ok: false };
		}
	}
	return drop
		? { ok: true, drop }
		: release
			? { ok: true, release }
			: { ok: true };
};

// Each player's chance of picking each school after him, from his interest
// in them: as a softmax, LAND_SPREAD interest points a factor of e.
export const softmaxOdds = (interests: { sid: number; interest: number }[]) => {
	const top = Math.max(...interests.map((x) => x.interest));
	const w = interests.map((x) => Math.exp((x.interest - top) / LAND_SPREAD));
	const total = w.reduce((a, b) => a + b, 0);
	return new Map(interests.map((x, i) => [x.sid, w[i]! / total]));
};
