import type { RecapPlay } from "./recapReel.ts";

// THE PLAYS OF THE YEAR: what a season keeps of its recap plays once its
// nights are past watching (see core/game/saveRecapReels.ts). A night's plays
// are kept only for its recap; these outlive it, for the Season in Review to
// play in 3D. Pure, over the plays the rows hold.

// How many of a season's plays are kept, the biggest first - and no more of
// them than this one man's, so the year isn't one dunker's.
export const YEAR_PLAYS = 10;
export const YEAR_PLAYS_EACH = 2;
// And no more of one kind (dunks, threes...) than this, as a top ten is.
export const YEAR_PLAYS_KIND = 4;
// And the best of the game that decided the title.
export const CLINCH_PLAYS = 3;

// A playoff game's plays count for more than a regular season night's: the
// same dunk means more in May.
export const PLAYOFF_STAKES = 1.5;

export type YearCandidate = {
	gid: number;
	play: RecapPlay;
	playoffs: boolean;
};

export const yearWeight = (c: YearCandidate) =>
	c.play.w * (c.playoffs ? PLAYOFF_STAKES : 1);

// The season's best plays, biggest first.
export const rankYearPlays = (candidates: readonly YearCandidate[]) => {
	const ranked = [...candidates]
		.filter((c) => !c.play.garbage || c.play.winner !== undefined)
		.sort(
			(a, b) =>
				yearWeight(b) - yearWeight(a) || a.gid - b.gid || a.play.i - b.play.i,
		);
	const each = new Map<number, number>();
	const kinds = new Map<string, number>();
	const out: YearCandidate[] = [];
	for (const c of ranked) {
		if (out.length >= YEAR_PLAYS) {
			break;
		}
		const n = each.get(c.play.pid) ?? 0;
		const k = kinds.get(c.play.kind) ?? 0;
		if (n >= YEAR_PLAYS_EACH || k >= YEAR_PLAYS_KIND) {
			continue;
		}
		each.set(c.play.pid, n + 1);
		kinds.set(c.play.kind, k + 1);
		out.push(c);
	}
	return out;
};

// The best plays of the title's deciding game, in the order they happened.
export const clinchPlays = (
	candidates: readonly YearCandidate[],
	clinchGid: number | undefined,
) =>
	clinchGid === undefined
		? []
		: candidates
				.filter((c) => c.gid === clinchGid)
				.sort((a, b) => b.play.w - a.play.w)
				.slice(0, CLINCH_PLAYS)
				.sort((a, b) => a.play.i - b.play.i);
