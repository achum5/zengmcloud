import {
	COLLEGE_SEASONS,
	isCommittedHighSchooler,
} from "../../../common/college.ts";
import { leaveSchoolLineup } from "./lineup.ts";
import { PLAYER } from "../../../common/constants.ts";
import type { Player, PlayerWithoutKey } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { getDraftClassSize } from "../draft/genPlayersWithoutSaving.ts";
import { collegeLevelPlayers } from "./players.ts";
import { boardValueOf, draftBoardNow } from "./declare.ts";
import {
	collegeFeedsDraft,
	collegeReplacesReal,
	isRealAtCollege,
	realClassYears,
	realDraftYear,
} from "./realDraft.ts";

export {
	isRealAtCollege,
	keepsRealDraftYear,
	realDraftYear,
} from "./realDraft.ts";

// The pro draft class in a league with a college level: the college players
// who leave school, plus about 1 in 5 from overseas or pro development
// (Alex, 2026-12-04; 13 of 59 picks in 2025), who are generated the normal
// way. A class with real players in it is left alone, and college feeds the
// draft once the real classes run out.

export const OVERSEAS_SHARE = 0.2;

const collegeOn = () => g.get("collegeLevel") && __SPORT === "basketball";

// Prospects in a class who didn't come from the college level.
export const overseasTarget = () =>
	Math.round(getDraftClassSize().baseNumPlayers * OVERSEAS_SHARE);

export const isFromCollege = (p: { school?: unknown }) =>
	p.school !== undefined;

// (Moved to realDraft.ts, which declare.ts reads too.)
export { collegeFeedsDraft, collegeReplacesReal };

// n of a generated class, international players more likely than American
// ones (most Americans go to college), keeping the class's spread of talent.
export const pickOverseas = <T extends PlayerWithoutKey>(
	players: T[],
	n: number,
) => {
	const keyed = players.map((p) => ({
		p,
		key: Math.random() * (helpers.getCountry(p.born.loc) === "USA" ? 0.35 : 1),
	}));
	keyed.sort((a, b) => b.key - a.key);
	return {
		kept: keyed.slice(0, n).map((row) => row.p),
		dropped: keyed.slice(n).map((row) => row.p),
	};
};

// The college players leaving school this season (seniors out of
// eligibility and underclassmen who declared), split between the draft
// class and the rest: the class has room for as many as it takes beyond its
// overseas prospects. Underclassmen first, best first (any past the room
// withdraw and stay in school), then the best seniors; seniors who don't
// make it retire.
export const splitLeavers = <
	T extends { value: number; school?: { exit?: string } },
>(
	leavers: { p: T; senior: boolean }[],
	classPlayers: { school?: unknown }[],
) => {
	const room = Math.max(
		0,
		getDraftClassSize().baseNumPlayers -
			classPlayers.filter((p) => !isFromCollege(p)).length,
	);
	const byValue = (a: { p: T }, b: { p: T }) => b.p.value - a.p.value;
	const under = leavers.filter((row) => !row.senior).sort(byValue);
	const seniors = leavers.filter((row) => row.senior).sort(byValue);
	const underIn = under.slice(0, room);
	const seniorsIn = seniors.slice(0, room - underIn.length);
	return {
		toDraft: [...underIn, ...seniorsIn].sort(byValue),
		withdraw: under.slice(room),
		retire: seniors.slice(seniorsIn.length),
	};
};

// A college player entering the draft: a draft prospect like any other.
export const enterDraft = (p: Player, schoolName: string) => {
	const season = g.get("season");
	p.tid = PLAYER.UNDRAFTED;
	p.college = schoolName;
	p.draft.year = season;
	p.school!.exit = "draft";
	// His school's lineup and minutes stay behind.
	leaveSchoolLineup(p);
	// His ratings are as of this season, as a prospect's are as of his draft.
	p.ratings.at(-1)!.season = season;
};

// Trade values of the picks in classes college hasn't filled yet: the best
// college players now stand in for the college part of each such class.
export const collegeProspectValues = async (
	draftYears: Iterable<number>,
	classes: Map<number, Player[]>,
	valueOf: (p: Player) => number,
) => {
	const out = new Map<number, number[]>();
	if (!collegeOn()) {
		return out;
	}
	let collegeValues: number[] | undefined;
	const { baseNumPlayers } = getDraftClassSize();
	const collegePlayers = await collegeLevelPlayers();
	// Real players at school whose real classes are kept: in their own (the
	// committed ones are in their classes already).
	const realKept = Map.groupBy(collegePlayers.filter(isRealAtCollege), (p) =>
		realDraftYear(p),
	);
	for (const draftYear of draftYears) {
		const classPlayers = classes.get(draftYear) ?? [];
		const real = realKept.get(draftYear) ?? [];
		if (
			!collegeFeedsDraft(draftYear, [...classPlayers, ...real]) ||
			classPlayers.some((p) => p.school?.exit === "draft")
		) {
			if (real.length > 0) {
				out.set(draftYear, real.map(valueOf));
			}
			continue;
		}
		if (!collegeValues) {
			collegeValues = collegePlayers
				.filter((p) => p.school && !isRealAtCollege(p))
				.map(valueOf)
				.sort((a, b) => b - a);
		}
		const room = Math.max(0, baseNumPlayers - classPlayers.length);
		out.set(draftYear, collegeValues.slice(0, room));
	}
	return out;
};

// Underclassmen leaving for a draft by class year (freshman first), on a
// 30-team board with a class of 56 from college, as the declare odds
// (declare.ts) have them in 20-season probes.
export const LEAVERS_BY_YEAR = [15, 7, 4, 3];

const leaversByYear = (prosPerClass: number) =>
	LEAVERS_BY_YEAR.map((n) => (n * prosPerClass) / 56);

// His first college season: his school's, or a high school recruit's
// (recruited the season before he enrolls, recruiting.ts), signed or not.
// Undefined for anyone else (a transfer in the portal has his school's).
export const firstCollegeSeasonOf = (p: {
	school?: { year0: number };
	recruit?: { season: number; transfer?: unknown };
}) =>
	p.school?.year0 ??
	(p.recruit && !p.recruit.transfer ? p.recruit.season + 1 : undefined);

// The draft year each college player is expected to leave school in: the
// best of each class (by first season) go first, as many as are expected
// to leave in each class year (`perYear`, freshman first: by default the
// usual numbers, LEAVERS_BY_YEAR), the rest when their eligibility runs
// out. `firstSeason` is the first college season still to be played. A high
// school recruit is in the class he'll enroll with: a phenom is a projected
// one-and-done like the best freshmen are (before 2026-12-08 recruits were
// in no class, so Draft Scouting's next class had none of the high school
// stars a pro league lists in it).
export const projectedDraftYears = <
	T extends {
		value: number;
		school?: { year0: number };
		recruit?: { season: number; transfer?: unknown };
	},
>(
	players: T[],
	firstSeason: number,
	prosPerClass: number,
	perYear = leaversByYear(prosPerClass),
	valueOf = (p: T) => p.value,
) => {
	const out = new Map<T, { draftYear: number; senior: boolean }>();
	for (const [year0, rows] of Map.groupBy(
		players.filter((p) => firstCollegeSeasonOf(p) !== undefined),
		(p) => firstCollegeSeasonOf(p)!,
	)) {
		const ranked = [...rows].sort((a, b) => valueOf(b) - valueOf(a));
		let i = 0;
		for (
			let season = Math.max(firstSeason, year0);
			season < year0 + COLLEGE_SEASONS - 1;
			season++
		) {
			const n = Math.round(perYear[season - year0] ?? 0);
			for (const p of ranked.slice(i, i + n)) {
				out.set(p, { draftYear: season, senior: false });
			}
			i += n;
		}
		for (const p of ranked.slice(i)) {
			out.set(p, { draftYear: year0 + COLLEGE_SEASONS - 1, senior: true });
		}
	}
	return out;
};

// A high school player committed to a school, still waiting to enroll
// (common/college.ts).
export const isCommitted = isCommittedHighSchooler;

// The college players (and committed high schoolers) expected in each draft
// class that college fills, for Draft Scouting. The coming draft's: the
// underclassmen with a real chance of going (declare.ts; once they've
// declared, those who did), each with his chance, then as many seniors as
// fill the class after its overseas share and the underclassmen expected
// in it. Later drafts': each class's best as many as usually leave in each
// class year (this board's expected numbers), then its seniors, as
// splitLeavers fills a class, underclassmen first.
export const projectCollegeProspects = async () => {
	const out = new Map<number, Player[]>();
	const chances = new Map<number, number>();
	// The coming draft's projected picks on the board (everyone on it).
	const picks = new Map<number, number>();
	if (!collegeOn()) {
		return { classes: out, chances, picks, draftSeason: undefined };
	}
	const board = await draftBoardNow();
	const firstSeason = board.draftSeason;
	for (const [pid, odds] of board.odds) {
		picks.set(pid, odds.pick);
	}
	// Ordered as the scouts rate them, as Draft Scouting lists them and the
	// board ranks them (declare.ts).
	const scoutValue = await boardValueOf("scouts");
	const values = new Map<Player, number>();
	const valueOf = (p: Player) => {
		let v = values.get(p);
		if (v === undefined) {
			v = scoutValue(p);
			values.set(p, v);
		}
		return v;
	};
	const prospects = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	);
	const all = await collegeLevelPlayers();
	// Real players whose real classes are kept go in their own draft years
	// (realDraft.ts), the rest as projected here.
	const realKept = Map.groupBy(all.filter(isRealAtCollege), (p) =>
		Math.max(firstSeason, realDraftYear(p)),
	);
	const pool = all.filter((p) => !isRealAtCollege(p));
	const { baseNumPlayers } = getDraftClassSize();
	const prosPerClass = Math.round(baseNumPlayers * (1 - OVERSEAS_SHARE));

	// Expected leavers by class year on this board, for later drafts.
	const byPid = new Map(pool.map((p) => [p.pid, p]));
	const perYear = [0, 0, 0, 0];
	for (const [pid, odds] of board.odds) {
		const p = byPid.get(pid);
		if (p?.school) {
			const i = firstSeason - p.school.year0;
			if (i >= 0 && i < perYear.length) {
				perYear[i]! += odds.chance;
			}
		}
	}
	// The coming draft: its underclassmen from the board, and everyone at
	// school out of eligibility after this season.
	const coming: { p: Player; draftYear: number; senior: boolean }[] = [];
	let expectedUnder = 0;
	for (const p of pool) {
		const odds = board.odds.get(p.pid);
		if (odds && !odds.final) {
			expectedUnder += odds.chance;
			if (odds.chance >= (board.declared ? 0 : 0.05)) {
				coming.push({ p, draftYear: firstSeason, senior: false });
				chances.set(p.pid, odds.chance);
			}
		} else if (
			p.school &&
			p.school.exit === undefined &&
			!p.recruit &&
			p.school.year0 <= firstSeason &&
			firstSeason - p.school.year0 + 1 >= COLLEGE_SEASONS
		) {
			coming.push({ p, draftYear: firstSeason, senior: true });
			// Out of eligibility: 100%.
			if (odds) {
				chances.set(p.pid, odds.chance);
			}
		}
	}
	const comingSet = new Set(coming.map((row) => row.p));
	const usual = leaversByYear(prosPerClass);
	const projected = projectedDraftYears(
		pool.filter((p) => !comingSet.has(p)),
		firstSeason + 1,
		prosPerClass,
		perYear.some((n) => n > 0) ? perYear : usual,
		valueOf,
	);
	const byYear = Map.groupBy(
		[...projected].map(([p, info]) => ({ p, ...info })),
		(row) => row.draftYear,
	);
	byYear.set(firstSeason, coming);

	const classes = Map.groupBy(prospects, (p) => p.draft.year);
	const realYears = realClassYears([...prospects, ...all]);
	const byValue = (a: { p: Player }, b: { p: Player }) =>
		valueOf(b.p) - valueOf(a.p);
	for (const [year, rows] of byYear) {
		const classPlayers = classes.get(year) ?? [];
		if (
			!collegeFeedsDraft(year, [...classPlayers, ...(realKept.get(year) ?? [])])
		) {
			continue;
		}
		// (A high schooler waiting for his recruiting class, in his draft
		// class till then, isn't one of the overseas share.)
		const overseas = classPlayers.filter(
			(p) => !isFromCollege(p) && p.collegeRecruitYear0 === undefined,
		).length;
		const declared = classPlayers.filter(
			(p) => p.school?.exit === "draft",
		).length;
		// (A real class gets no made-up overseas players: genPlayers.)
		const room = Math.max(
			0,
			baseNumPlayers -
				(realYears.has(year)
					? overseas
					: Math.max(overseas, overseasTarget())) -
				declared,
		);
		const under = rows.filter((row) => !row.senior).sort(byValue);
		const seniors = rows.filter((row) => row.senior).sort(byValue);
		if (year === firstSeason) {
			// Every underclassman with a chance, and the seniors the class
			// is expected to have room for.
			const seniorRoom = Math.max(0, room - Math.round(expectedUnder));
			out.set(year, [
				...under.map((row) => row.p),
				...seniors.slice(0, seniorRoom).map((row) => row.p),
			]);
		} else {
			out.set(
				year,
				[...under, ...seniors].slice(0, room).map((row) => row.p),
			);
		}
	}
	for (const [year, players] of realKept) {
		out.set(year, [...(out.get(year) ?? []), ...players]);
	}
	// Those in the coming draft's real class are going, and those already in
	// it (overseas prospects, college players who entered): 100%.
	for (const p of [
		...(realKept.get(firstSeason) ?? []),
		...(classes.get(firstSeason) ?? []),
	]) {
		const odds = board.odds.get(p.pid);
		if (odds) {
			chances.set(p.pid, odds.chance);
		}
	}
	return { classes: out, chances, picks, draftSeason: firstSeason };
};
