import { COLLEGE_SEASONS } from "../../../common/college.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import type { Player } from "../../../common/types.ts";
import { g, local } from "../../util/index.ts";
import { developSeasonSync } from "../player/developSeason.ts";
import ovr from "../player/ovr.ts";
import { potEstimatorBasketballWithoutNoise } from "../player/potEstimator.ts";
import valueCombineOvrPot from "../player/valueCombineOvrPot.ts";
import {
	boardRows,
	boardSeason,
	draftOdds,
	rankBoard,
	stockText,
} from "./declare.ts";
import { schoolRanksNow } from "./ranks.ts";
import { keepsRealDraftYear, realDraftYear } from "./realDraft.ts";

// A recruit's (or portal player's) projected draft year, as the mock drafts
// have him: the draft he's most likely to go in, and where.
//
// Each draft ahead is taken to look like the coming one (declare.ts's
// board: everyone who could be in it by value, an underclassman counting as
// his chance to go). His ratings are developed season by season as the game
// develops them, a few times over, and each season his worth puts him at a
// pick on that board; at that pick he goes with his chance to leave
// (draftOdds), and out of eligibility he's in. The year with the most of
// him drafted is his projected year, shown only when the middle of his
// picks that year is a real pick (he's on the mock).

export type DraftProjection = {
	year: number;
	pick: number;
	text: string;
};

const SIMS = 15;

let cache:
	| { key: string; byPid: Map<number, DraftProjection | undefined> }
	| undefined;

// (For tests.)
export const clearDraftProjections = () => {
	cache = undefined;
};

export const draftProjections = async (players: Player[]) => {
	const season = g.get("season");
	const draftSeason0 = boardSeason();
	const key = `${g.get("lid")}:${season}:${g.get("phase")}:${draftSeason0}`;
	if (cache?.key !== key) {
		cache = { key, byPid: new Map() };
	}
	const out = new Map<number, DraftProjection>();
	const todo = players.filter((p) => !cache!.byPid.has(p.pid));
	if (todo.length > 0) {
		const made = await project(todo, draftSeason0);
		for (const p of todo) {
			cache.byPid.set(p.pid, made.get(p.pid));
		}
	}
	for (const p of players) {
		const proj = cache.byPid.get(p.pid);
		if (proj) {
			out.set(p.pid, proj);
		}
	}
	return out;
};

const median = (xs: number[]) => {
	const sorted = [...xs].sort((a, b) => a - b);
	return sorted[Math.floor(sorted.length / 2)]!;
};

const project = async (players: Player[], draftSeason0: number) => {
	const out = new Map<number, DraftProjection>();
	const season = g.get("season");
	const rows = await boardRows(draftSeason0);
	if (rows.length === 0) {
		return out;
	}
	const ranks = schoolRanksNow();
	const rankOf = (sid: number) => ranks.get(sid);
	const odds = rankBoard(rows, rankOf);

	// The board as values, best first, with how much of each is in the draft.
	const board = rows
		.map((row) => ({
			value: row.value ?? row.p.value,
			weight: row.year === undefined ? 1 : (odds.get(row.p.pid)?.chance ?? 0),
		}))
		.sort((a, b) => b.value - a.value);
	const above: number[] = [0];
	for (const row of board) {
		above.push(above.at(-1)! + row.weight);
	}
	const pickAt = (v: number) => {
		let lo = 0;
		let hi = board.length;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (board[mid]!.value > v) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		return Math.max(1, Math.round(1 + above[lo]!));
	};
	const lastPick = g.get("numActiveTeams") * g.get("numDraftRounds");

	// On the league's scale, as value() puts ovr and pot.
	const mean = local.playerOvrMean;
	const std = local.playerOvrStd;
	const norm = (x: number) =>
		std > 0 ? ((x - mean) / std) * 10 + 47 : x - mean + 47;

	const realRandom = Math.random;
	try {
		for (const p of players) {
			const rec = p.recruit;
			const ratings0 = p.ratings.at(-1);
			if (!rec || !ratings0) {
				continue;
			}
			// A high schooler's ratings are his freshman season's (no
			// development in his first preseason: collegePreseason), so his
			// first draft is after it and each later one a season's growth on.
			const highSchool = !rec.transfer;
			const year0 = highSchool ? rec.season + 1 : (p.school?.year0 ?? season);
			const lastDevelop = highSchool ? rec.season + 1 : season;
			const first = Math.max(highSchool ? year0 : draftSeason0, year0);
			let years: number[] = [];
			for (let y = first; y - year0 + 1 <= COLLEGE_SEASONS; y++) {
				years.push(y);
			}
			const real = keepsRealDraftYear(p);
			if (real) {
				const y = realDraftYear({
					draft: p.draft,
					school: { year0 },
				});
				years = years.filter((x) => x === y);
			}
			if (years.length === 0) {
				continue;
			}

			const pot0 = potEstimatorBasketballWithoutNoise(
				ratings0.ovr,
				lastDevelop - p.born.year,
			);
			Math.random = makeSeededRandom(p.pid * 7919 + rec.season);
			const drafted = new Map<number, number>();
			const picks = new Map<number, number[]>();
			for (let sim = 0; sim < SIMS; sim++) {
				const r = { ...ratings0 };
				let developedTo = lastDevelop;
				let survive = 1;
				for (const y of years) {
					// Grown through the preseasons before this draft.
					while (developedTo < y) {
						developedTo += 1;
						developSeasonSync(
							r,
							developedTo - p.born.year,
							DEFAULT_LEVEL,
							undefined,
						);
						r.ovr = ovr(r);
						// His potential moves as the estimate does, from where his
						// own stands now.
						r.pot = Math.max(
							r.ovr,
							ratings0.pot +
								potEstimatorBasketballWithoutNoise(
									r.ovr,
									developedTo - p.born.year,
								) -
								pot0,
						);
					}
					const o = norm(r.ovr);
					// (His age as value() takes it in that draft's season.)
					const v = valueCombineOvrPot(
						o,
						Math.max(o, norm(r.pot)),
						Math.max(y, p.draft.year) - p.born.year,
					);
					const pick = pickAt(v);
					picks.set(y, [...(picks.get(y) ?? []), pick]);
					const k = y - year0 + 1;
					const chance =
						real || k >= COLLEGE_SEASONS
							? 1
							: draftOdds({ ...p, ratings: [r] }, pick, k, rankOf).chance;
					if (pick <= lastPick) {
						drafted.set(y, (drafted.get(y) ?? 0) + survive * chance);
					}
					survive *= 1 - chance;
					if (survive < 0.01) {
						break;
					}
				}
			}

			let best: number | undefined;
			for (const [y, x] of drafted) {
				if (best === undefined || x > drafted.get(best)!) {
					best = y;
				}
			}
			if (best === undefined) {
				continue;
			}
			const pick = median(picks.get(best)!);
			if (pick <= lastPick) {
				out.set(p.pid, { year: best, pick, text: stockText(pick) });
			}
		}
	} finally {
		Math.random = realRandom;
	}
	return out;
};
