import { COLLEGE_SEASONS } from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import type { Player, PlayerWithoutKey } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { getDraftClassSize } from "../draft/genPlayersWithoutSaving.ts";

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

// Does this draft class come from the college level? From the season the
// schools arrived, unless the class has real players.
export const collegeFeedsDraft = (
	draftYear: number,
	classPlayers: { real?: boolean }[],
) => {
	if (!collegeOn()) {
		return false;
	}
	const from = g.get("collegeDraftFrom");
	if (from === undefined || draftYear < from) {
		return false;
	}
	return !classPlayers.some((p) => p.real);
};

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

// The underclassmen who declare: in each class, the players a normal draft
// class would still have in college, best first, each going with a
// chance of a half, as normal draft classes are made (half of those left
// each year, genPlayersWithoutSaving); the very best of a class more
// likely. So a freshman class's top 56 or so lose about half in their first
// year, a quarter of the rest the next...
export const pickDeclarers = <T extends { value: number }>(
	underclassmen: { p: T; year: number }[],
	prosPerClass: number,
) => {
	const declared: T[] = [];
	const rate = g.get("collegeDepartureRate");
	for (const [year, rows] of Map.groupBy(underclassmen, (row) => row.year)) {
		const left = Math.round(prosPerClass * 0.5 ** (year - 1));
		const ranked = rows
			.map((row) => row.p)
			.sort((a, b) => b.value - a.value)
			.slice(0, left);
		for (const [i, p] of ranked.entries()) {
			// The last year a normal class takes anyone, everyone left goes.
			const chance = year >= COLLEGE_SEASONS - 1 ? 0.95 : i < 5 ? 0.8 : 0.5;
			if (Math.random() < Math.min(0.95, chance * rate)) {
				declared.push(p);
			}
		}
	}
	return declared;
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
	for (const draftYear of draftYears) {
		const classPlayers = classes.get(draftYear) ?? [];
		if (
			!collegeFeedsDraft(draftYear, classPlayers) ||
			classPlayers.some((p) => p.school?.exit === "draft")
		) {
			continue;
		}
		if (!collegeValues) {
			const collegePlayers = await idb.cache.players.indexGetAll(
				"playersByTid",
				PLAYER.COLLEGE,
			);
			collegeValues = collegePlayers.map(valueOf).sort((a, b) => b - a);
		}
		const room = Math.max(0, baseNumPlayers - classPlayers.length);
		out.set(draftYear, collegeValues.slice(0, room));
	}
	return out;
};
