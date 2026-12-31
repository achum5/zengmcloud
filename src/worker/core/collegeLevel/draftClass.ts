import {
	COLLEGE_SEASONS,
	collegeLineName,
	isCommittedHighSchooler,
} from "../../../common/college.ts";
import { leaveSchoolLineup } from "./lineup.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import type { Player, PlayerWithoutKey } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { getDraftClassSize } from "../draft/genPlayersWithoutSaving.ts";
import { collegeLevelPlayers } from "./players.ts";
import { boardSeason, boardValueOf, draftBoardNow } from "./declare.ts";
import { draftProjections } from "./draftProjection.ts";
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

// A college player entering the draft: a draft prospect like any other,
// his College line his school's (collegeLineName: "Georgia", not "Bulldogs").
export const enterDraft = (p: Player) => {
	const season = g.get("season");
	p.tid = PLAYER.UNDRAFTED;
	p.college = collegeLineName(g.get("schoolInfoCache"), p.school!.sid) ?? "";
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

export const leaversByYear = (prosPerClass: number) =>
	LEAVERS_BY_YEAR.map((n) => (n * prosPerClass) / 56);

// The draft year each of a class's players is expected to go in, best
// first: as many as usually leave in each class year from `firstSeason` on
// (`perYear`, freshman first), the rest when their eligibility runs out.
export const draftYearsByRank = (
	year0: number,
	firstSeason: number,
	n: number,
	perYear: number[],
) => {
	const years: number[] = [];
	for (
		let season = Math.max(firstSeason, year0);
		season < year0 + COLLEGE_SEASONS - 1;
		season++
	) {
		const count = Math.round(perYear[season - year0] ?? 0);
		for (let i = 0; i < count && years.length < n; i++) {
			years.push(season);
		}
	}
	while (years.length < n) {
		years.push(year0 + COLLEGE_SEASONS - 1);
	}
	return years;
};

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
		const years = draftYearsByRank(year0, firstSeason, ranked.length, perYear);
		for (const [i, p] of ranked.entries()) {
			const draftYear = years[i]!;
			out.set(p, {
				draftYear,
				senior: draftYear === year0 + COLLEGE_SEASONS - 1,
			});
		}
	}
	return out;
};

// A high school player committed to a school, still waiting to enroll
// (common/college.ts).
export const isCommitted = isCommittedHighSchooler;

// The share of his chance at which a player is on the mock: above it he's
// projected to go, and takes a pick from everyone below him.
export const PROJECTED_IN = 0.5;

// Where a player stands in the coming draft as every page shows it (Alex,
// 2026-12-09: Dailyn Swain was #27 on Draft Scouting and "proj. pick 26" on
// his page). Rank: his place on Draft Scouting's list of the class.
// Pick: his projected pick, as a mock draft has it - one after the players
// above him on that list who are projected to go (PROJECTED_IN or more), so
// it's his rank less those above him projected to go back to school; for
// one projected to go back himself, where he'd go if he went. (The declare
// odds still come from the expected pick, declare.ts rankBoard, each player
// above counting as his chance; before 2026-12-09 that fraction was shown,
// and it drifted from the list's numbers a pick for every few players
// above with odds short of 100%.)
export type ShownPick = { rank?: number; pick: number };

// The coming draft as Draft Scouting lists it, on the scouts' board: the
// class's prospects (overseas, and college players who entered), real
// players at school whose real class it is, every underclassman with a real
// chance of going (declare.ts; once they've declared, those who did), each
// with his chance, and as many players out of eligibility as fill the class
// after its overseas share and the underclassmen expected in it, best
// first. Those out of eligibility who don't make it finish their careers
// (splitLeavers), so they have no odds here (before 2026-12-09 every
// 5th-year in the country showed "Draft odds: 100%").
export const comingDraftClass = async () => {
	const board = await draftBoardNow();
	const draftSeason = board.draftSeason;
	const odds = new Map(board.odds);
	const prospects = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	);
	const all = await collegeLevelPlayers();
	const classPlayers = prospects.filter((p) => p.draft.year === draftSeason);
	// Real players whose real classes are kept: this one's, if theirs is.
	const realKept = all.filter(
		(p) =>
			isRealAtCollege(p) &&
			Math.max(draftSeason, realDraftYear(p)) === draftSeason,
	);
	const pool = all.filter((p) => !isRealAtCollege(p));

	// Ordered as the scouts rate them, as Draft Scouting lists them and the
	// board ranks them (declare.ts).
	const values = new Map<number, number>();
	for (const row of board.rows) {
		values.set(row.p.pid, row.value ?? row.p.value);
	}
	const scoutValue = await boardValueOf("scouts");
	const valueOf = (p: Player) => {
		let v = values.get(p.pid);
		if (v === undefined) {
			v = scoutValue(p);
			values.set(p.pid, v);
		}
		return v;
	};
	const byValue = (a: Player, b: Player) =>
		valueOf(b) - valueOf(a) || a.pid - b.pid;

	const chances = new Map<number, number>();
	const under: Player[] = [];
	const seniors: Player[] = [];
	let expectedUnder = 0;
	for (const p of pool) {
		const o = odds.get(p.pid);
		if (o && !o.final) {
			expectedUnder += o.chance;
			if (o.chance >= (board.declared ? 0 : 0.05)) {
				under.push(p);
				chances.set(p.pid, o.chance);
			}
		} else if (
			p.school &&
			p.school.exit === undefined &&
			!p.recruit &&
			p.school.year0 <= draftSeason &&
			draftSeason - p.school.year0 + 1 >= COLLEGE_SEASONS
		) {
			seniors.push(p);
		}
	}
	under.sort(byValue);
	seniors.sort(byValue);

	// The college players in it.
	const listed: Player[] = [];
	const feeds = collegeFeedsDraft(draftSeason, [...classPlayers, ...realKept]);
	if (feeds) {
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
			getDraftClassSize().baseNumPlayers -
				(realClassYears([...prospects, ...all]).has(draftSeason)
					? overseas
					: Math.max(overseas, overseasTarget())) -
				declared,
		);
		const seniorRoom = Math.max(0, room - Math.round(expectedUnder));
		listed.push(...under, ...seniors.slice(0, seniorRoom));
	}
	listed.push(...realKept);
	const inClass = new Set([...listed, ...classPlayers].map((p) => p.pid));
	for (const p of seniors) {
		if (inClass.has(p.pid)) {
			chances.set(p.pid, 1);
		} else {
			odds.delete(p.pid);
		}
	}
	// Those in it for sure: 100%.
	for (const p of [...realKept, ...classPlayers]) {
		const o = odds.get(p.pid);
		if (o) {
			chances.set(p.pid, o.chance);
		}
	}

	// Each one's rank and projected pick, down the list.
	const shown = new Map<number, ShownPick>();
	const everyone = new Map<number, Player>();
	for (const row of board.rows) {
		everyone.set(row.p.pid, row.p);
	}
	for (const p of [...classPlayers, ...listed]) {
		everyone.set(p.pid, p);
	}
	let rank = 0;
	let going = 0;
	for (const p of [...everyone.values()].sort(byValue)) {
		const o = odds.get(p.pid);
		if (inClass.has(p.pid)) {
			rank += 1;
			shown.set(p.pid, { rank, pick: going + 1 });
			if ((o?.chance ?? 1) >= PROJECTED_IN) {
				going += 1;
			}
		} else if (o) {
			// (Not on the list, a long shot: where he'd go if he went.)
			shown.set(p.pid, { pick: going + 1 });
		}
	}

	return {
		draftSeason,
		declared: board.declared,
		// Each one's odds as the pages show them: the board's, less those out
		// of eligibility who aren't in the class.
		odds,
		shown,
		chances,
		// The college players in it, and those (with a chance) who aren't:
		// not in a later class.
		listed,
		considered: new Set([...under, ...seniors]),
		feeds,
		valueOf,
		prospects,
		all,
		pool,
		rows: board.rows,
		boardOdds: board.odds,
	};
};

export type ComingDraftClass = Awaited<ReturnType<typeof comingDraftClass>>;

// The draft's last pick: a projected pick past it is undrafted.
export const lastPickNow = () =>
	g.get("numActiveTeams") * g.get("numDraftRounds");

// Recruits looked at for a mock draft: more than ever make one (the best 50
// or so of a class).
const MOCK_RECRUITS = 250;

// The college players (and committed high schoolers) expected in each draft
// class that college fills, for Draft Scouting. The coming draft's as
// comingDraftClass lists it. Later drafts': each class's best as many as
// usually leave in each class year (this board's expected numbers), then
// its seniors, as splitLeavers fills a class, underclassmen first.
export const projectCollegeProspects = async () => {
	const out = new Map<number, Player[]>();
	if (!collegeOn()) {
		return {
			classes: out,
			chances: new Map<number, number>(),
			shown: new Map<number, ShownPick>(),
			draftSeason: undefined,
		};
	}
	const coming = await comingDraftClass();
	const firstSeason = coming.draftSeason;
	const { valueOf, prospects, all, pool } = coming;
	// Real players whose real classes are kept go in their own draft years
	// (realDraft.ts), the rest as projected here.
	const realKept = Map.groupBy(all.filter(isRealAtCollege), (p) =>
		Math.max(firstSeason, realDraftYear(p)),
	);
	const { baseNumPlayers } = getDraftClassSize();
	const prosPerClass = Math.round(baseNumPlayers * (1 - OVERSEAS_SHARE));

	// Expected leavers by class year on this board, for later drafts.
	const byPid = new Map(pool.map((p) => [p.pid, p]));
	const perYear = [0, 0, 0, 0];
	for (const [pid, odds] of coming.boardOdds) {
		const p = byPid.get(pid);
		if (p?.school) {
			const i = firstSeason - p.school.year0;
			if (i >= 0 && i < perYear.length) {
				perYear[i]! += odds.chance;
			}
		}
	}
	const usual = leaversByYear(prosPerClass);
	const later = pool.filter((p) => !coming.considered.has(p));
	const projected = projectedDraftYears(
		later,
		firstSeason + 1,
		prosPerClass,
		perYear.some((n) => n > 0) ? perYear : usual,
		valueOf,
	);
	// A recruit (or portal player) the Recruiting page has on a mock draft
	// (draftProjection.ts) is in that draft's class here too (Alex,
	// 2026-12-09: before, about half of them were listed a year or more off
	// the year their recruiting said). Only a class's best can be on a mock.
	const recruits = later
		.filter((p) => p.recruit)
		.sort((a, b) => valueOf(b) - valueOf(a))
		.slice(0, MOCK_RECRUITS);
	const recruitOf = new Map(recruits.map((p) => [p.pid, p]));
	const onMock = new Set<Player>();
	for (const [pid, proj] of await draftProjections(recruits)) {
		const p = recruitOf.get(pid)!;
		const year0 = firstCollegeSeasonOf(p);
		if (proj.year > firstSeason && year0 !== undefined) {
			onMock.add(p);
			projected.set(p, {
				draftYear: proj.year,
				senior: proj.year - year0 + 1 >= COLLEGE_SEASONS,
			});
		}
	}
	const byYear = Map.groupBy(
		[...projected].map(([p, info]) => ({ p, ...info })),
		(row) => row.draftYear,
	);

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
		// (Those on a mock first: they're in it.)
		const mocked = rows.filter((row) => onMock.has(row.p)).sort(byValue);
		const under = rows
			.filter((row) => !row.senior && !onMock.has(row.p))
			.sort(byValue);
		const seniors = rows
			.filter((row) => row.senior && !onMock.has(row.p))
			.sort(byValue);
		out.set(
			year,
			[...mocked, ...under, ...seniors].slice(0, room).map((row) => row.p),
		);
	}
	for (const [year, players] of realKept) {
		if (year !== firstSeason) {
			out.set(year, [...(out.get(year) ?? []), ...players]);
		}
	}
	// (Its real players are in its list already.)
	if (coming.listed.length > 0) {
		out.set(firstSeason, coming.listed);
	}
	return {
		classes: out,
		chances: coming.chances,
		shown: coming.shown,
		draftSeason: firstSeason,
	};
};

// The college players the pro side lists as draft prospects, each with the
// draft he's listed in: every coming class's expected leavers, as Draft
// Scouting lists them. Till he declares he's at school (or committed out of
// high school), so pro lists that show a pro league's draft prospects
// (Player Ratings, Player Bios) show him as one of that draft's, as BBGM
// shows its own (a league mate 12-16: undeclared prospects were missing
// from Player Ratings). Pass projectCollegeProspects' result if it's at
// hand.
export const listedCollegeProspects = async (
	projected?: Awaited<ReturnType<typeof projectCollegeProspects>>,
) => {
	const out = new Map<Player, number>();
	if (!collegeOn() || g.get("phase") === PHASE.FANTASY_DRAFT) {
		return out;
	}
	// (Once a new draft class is made, before the next season starts, the
	// coming draft is next year's.)
	const firstSeason =
		g.get("season") + (g.get("phase") >= PHASE.RESIGN_PLAYERS ? 1 : 0);
	for (const [draftYear, players] of (
		projected ?? (await projectCollegeProspects())
	).classes) {
		if (draftYear < firstSeason) {
			continue;
		}
		for (const p of players) {
			out.set(p, draftYear);
		}
	}
	return out;
};

// A listed college prospect as a pro list shows him: a prospect of the draft
// he's listed in (this copy only).
export const asListedProspect = (p: Player, draftYear: number): Player => ({
	...p,
	tid: PLAYER.UNDRAFTED,
	draft: { ...p.draft, year: draftYear },
});

// The part of a draft's class that is still at school, for what a pick in it
// is worth: each college player expected in it as the prospect he will be, as
// he is now (not as the scouts see him), with his chance of being in it. The
// coming draft's only (declare.ts boardSeason).
export const expectedFromCollege = async (draftYear: number) => {
	if (!collegeOn() || boardSeason() !== draftYear) {
		return [];
	}
	const { listed, chances } = await comingDraftClass();
	const valueNow = await boardValueOf("teams");
	const out: { p: Player; chance: number }[] = [];
	for (const p of listed) {
		const chance = chances.get(p.pid) ?? 1;
		if (chance > 0) {
			out.push({
				p: { ...asListedProspect(p, draftYear), value: valueNow(p) },
				chance,
			});
		}
	}
	return out;
};
