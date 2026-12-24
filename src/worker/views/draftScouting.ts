import { getLiveShown } from "../util/liveGameShown.ts";
import { PHASE, PLAYER, RATINGS } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import type { Player } from "../../common/types.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { last } from "../../common/utils.ts";
import { defineView } from "../util/defineView.ts";
import { player } from "../core/index.ts";
import { draftBoardView } from "../core/sync/draftBoard.ts";
import {
	lastPickNow,
	listedCollegeProspects,
	PROJECTED_IN,
	projectCollegeProspects,
	type ShownPick,
} from "../core/collegeLevel/draftClass.ts";
import { gainsBetween, ovrNow } from "../core/collegeLevel/setup.ts";
import { boardValueOf } from "../core/collegeLevel/declare.ts";
import { collegeClassLabel, schoolTid } from "../../common/college.ts";
import { collegeLineOf } from "../core/collegeLevel/stats.ts";
import type { RouteParams } from "../../ui/router/types.ts";

// draft_scouting/<season>: the page opened on that class (a college player's
// draft odds link here, for the draft he's projected in).
const processInputs = (params: RouteParams<"draftScouting">) => {
	const season =
		params.season === undefined ? Number.NaN : Number.parseInt(params.season);
	return {
		focusSeason: Number.isNaN(season) ? undefined : season,
	};
};

// His school, for a league with a college level: where he plays, or played.
const schoolOf = (p: Player) => {
	if (!p.school) {
		return undefined;
	}
	const info = g.get("schoolInfoCache")[p.school.sid];
	if (!info) {
		return undefined;
	}
	return {
		abbrev: info.abbrev,
		region: info.region,
		tid: schoolTid(p.school.sid),
		cid: info.cid,
		conf: (g.get("collegeConfs") ?? []).find((c) => c.cid === info.cid)?.abbrev,
	};
};

// A prospect's college stat line: his season at school added up, postseason
// included, as the college pages count it, per game.
const statLineOf = (p: Player, season: number) => {
	const line = collegeLineOf(p, season);
	if (!line || line.gp === 0) {
		return undefined;
	}
	const per = (x: number) => x / line.gp;
	const pct = (made: number, att: number) =>
		att > 0 ? (100 * made) / att : undefined;
	const tsa = line.fga + 0.44 * line.fta;
	return {
		gp: line.gp,
		min: per(line.min),
		pts: per(line.pts),
		trb: per(line.orb + line.drb),
		ast: per(line.ast),
		stl: per(line.stl),
		blk: per(line.blk),
		tov: per(line.tov),
		fgp: pct(line.fg, line.fga),
		tpp: pct(line.tp, line.tpa),
		ftp: pct(line.ft, line.fta),
		tsp: tsa > 0 ? (100 * line.pts) / (2 * tsa) : undefined,
		per: line.per,
	};
};

// The detail on a prospect beyond his ratings, from his whole player.
const detailOf = (p: Player, statsSeason: number | undefined) => {
	const season = g.get("season");
	const year0 = p.school?.year0 ?? p.collegeRecruitYear0;
	const classLabel =
		year0 === undefined
			? undefined
			: collegeClassLabel({ collegeYear0: year0 }, season);
	return {
		classLabel: classLabel || undefined,
		classYear: year0 === undefined ? undefined : season - year0 + 1,
		stats: statsSeason === undefined ? undefined : statLineOf(p, statsSeason),
	};
};

// The season whose college stats are shown: this one once
// anyone in the class has played in it, else the last one.
const statsSeasonOf = (players: Player[]) => {
	const season = g.get("season");
	return players.some((p) => (collegeLineOf(p, season)?.gp ?? 0) > 0)
		? season
		: season - 1;
};

// A prospect as Draft Scouting shows him in a league with a college level:
// as he is now (Alex, 2026-12-04), so a prospect whose ratings are as of
// his draft (made-up ones) has his ovr taken back to this season's. A
// college player's are already this season's. His draft year is the class
// he's listed in.
const asNow = (p: Player, draftYear: number): Player => {
	const ratings = p.ratings.map((row) => ({ ...row })) as typeof p.ratings;
	const row = last(ratings);
	row.ovr = ovrNow(row.ovr, p.born.year, row.season, g.get("season"));
	return { ...p, ratings, draft: { ...p.draft, year: draftYear } };
};

// How much his ovr is projected to grow from now to the draft he's listed
// in, by what a player gains each season at his age: shown beside today's,
// "41 (37)", as a pro league lists its prospects at their draft's ratings
// (Alex, 2026-12-08). 0 for this season's class.
export const ovrGainToDraft = (
	p: { born: { year: number }; ratings: { season: number; ovr: number }[] },
	draftYear: number,
	season: number,
) => {
	const row = p.ratings.at(-1)!;
	const atDraft =
		row.season <= draftYear
			? row.ovr + gainsBetween(p.born.year, row.season, draftYear)
			: row.ovr - gainsBetween(p.born.year, draftYear, row.season);
	return Math.max(
		0,
		Math.round(atDraft) - ovrNow(row.ovr, p.born.year, row.season, season),
	);
};

// His projected pick in the table, as a mock draft has it: none for one
// projected to go back to school (his page says where he'd go if he went),
// and past the draft's last pick he's undrafted.
const projOf = (shown: ShownPick | undefined, chance: number | undefined) =>
	shown && (chance ?? 1) >= PROJECTED_IN
		? { pick: shown.pick, lastPick: lastPickNow() }
		: undefined;

const getSeason = async (
	playersAll: Player[],
	season: number,
	draftChances: Map<number, number>,
	// With a college level: each one's value as the scouts rate him now, the
	// order of the draft board his odds and projected pick come from
	// (collegeLevel/declare.ts).
	scoutValues: Map<number, number> | undefined,
	// With a college level: each one's ovr growth to his draft (ovrGainToDraft).
	gainsToDraft: Map<number, number> | undefined,
	// With a college level, the coming draft's ranks and projected picks
	// (draftClass.ts comingDraftClass), the pages' own.
	detail: {
		collegeLevel: boolean;
		shown: Map<number, ShownPick>;
	},
) => {
	const liveShown = await getLiveShown();
	const playersAllFiltered = playersAll.filter((p) => p.draft.year === season);
	const schools = new Map(playersAllFiltered.map((p) => [p.pid, schoolOf(p)]));
	const statsSeason = detail.collegeLevel
		? statsSeasonOf(playersAllFiltered)
		: undefined;
	const details = new Map(
		playersAllFiltered.map((p) => [
			p.pid,
			// (A game still being played live isn't in his line yet.)
			detailOf(liveShown ? liveShown.player(p) : p, statsSeason),
		]),
	);
	const players = await player.formatAll(playersAllFiltered, {
		// imgURL so the table knows who is still on a photo rather than a face -
		// those are the rows that get the face-editor button.
		attrs: [
			"pid",
			"firstName",
			"lastName",
			"age",
			"valueFuzz",
			"watch",
			"imgURL",
			"hgt",
			"weight",
			"born",
			"college",
		],
		ratings: ["ovr", "pot", "skills", "pos", ...RATINGS],
		fuzz: true,
	});
	const sortValue = (pa: (typeof players)[number]) =>
		scoutValues?.get(pa.pid) ?? pa.valueFuzz;
	players.sort((a, b) => sortValue(b) - sortValue(a) || a.pid - b.pid);

	const players2 = addFirstNameShort(
		players.map((pa, i) => {
			const ratings = last(pa.ratings);

			return {
				pid: pa.pid,
				firstName: pa.firstName,
				lastName: pa.lastName,
				age: pa.age,
				watch: pa.watch,
				valueFuzz: pa.valueFuzz,
				imgURL: pa.imgURL,
				// Ratings - just take the only entry
				ovr: ratings.ovr,
				// (As the scouts see him now, plus his growth to the draft.)
				ovrDraft: gainsToDraft?.get(pa.pid)
					? Math.min(100, ratings.ovr + gainsToDraft.get(pa.pid)!)
					: undefined,
				pot: ratings.pot,
				skills: ratings.skills,
				pos: ratings.pos,
				rank: i + 1,
				school: schools.get(pa.pid),
				draftChance: draftChances.get(pa.pid),
				hgt: pa.hgt,
				weight: pa.weight,
				born: pa.born,
				college: pa.college,
				ratingValues: RATINGS.map((rating) => (ratings as any)[rating]),
				proj: projOf(detail.shown.get(pa.pid), draftChances.get(pa.pid)),
				...details.get(pa.pid)!,
			};
		}),
	);

	return {
		players: players2,
		season,
		statsSeason,
	};
};

export default defineView({
	id: "draftScouting",
	processInputs,
	load: async ({ inputs, prevInputs, updateEvents }) => {
		const { focusSeason } = inputs;
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("playerMovement") ||
			updateEvents.has("newPhase") ||
			prevInputs?.focusSeason !== focusSeason
		) {
			const fantasyDraft = g.get("phase") === PHASE.FANTASY_DRAFT;

			// In fantasy draft, use temp tid
			const tid = fantasyDraft
				? PLAYER.UNDRAFTED_FANTASY_TEMP
				: PLAYER.UNDRAFTED;

			// Once a new draft class is generated, if the next season hasn't started, need to bump up year numbers
			const seasonOffset = g.get("phase") >= PHASE.RESIGN_PLAYERS ? 1 : 0;

			const firstSeason = g.get("season") + seasonOffset;

			const players = (
				await idb.cache.players.indexGetAll("playersByDraftYearRetiredYear", [
					[firstSeason],
					[Infinity, Infinity],
				])
			).filter((p) => p.tid === tid);

			// With a college level, everyone is shown as he is now (with his
			// ovr projected to his draft beside it), and the
			// college players (and committed high schoolers) expected to leave
			// school for each class are listed with it before they declare, their
			// draft year set for this page's copy only.
			const collegeLevel = g.get("collegeLevel") && !fantasyDraft;
			const listed = collegeLevel
				? players.map((p) => asNow(p, p.draft.year))
				: [...players];
			// Each underclassman's chance of being in the coming draft.
			let draftChances = new Map<number, number>();
			let shown = new Map<number, ShownPick>();
			// The draft the board's picks are for.
			let picksSeason: number | undefined;
			let scoutValues: Map<number, number> | undefined;
			let gainsToDraft: Map<number, number> | undefined;
			if (collegeLevel) {
				const season = g.get("season");
				gainsToDraft = new Map(
					players.map((p) => [p.pid, ovrGainToDraft(p, p.draft.year, season)]),
				);
				const projected = await projectCollegeProspects();
				draftChances = projected.chances;
				shown = projected.shown;
				picksSeason = projected.draftSeason;
				const scoutValue = await boardValueOf("scouts");
				scoutValues = new Map(players.map((p) => [p.pid, scoutValue(p)]));
				for (const [p, draftYear] of await listedCollegeProspects(projected)) {
					scoutValues.set(p.pid, scoutValue(p));
					gainsToDraft.set(p.pid, ovrGainToDraft(p, draftYear, season));
					listed.push(asNow(p, draftYear));
				}
			}

			let maxDraftYear = firstSeason + 2;
			for (const p of listed) {
				if (p.draft.year > maxDraftYear) {
					maxDraftYear = p.draft.year;
				}
			}
			const draftYears: number[] = [];
			for (let season = firstSeason; season <= maxDraftYear; season++) {
				draftYears.push(season);
			}

			// One class at a time, picked in the year dropdown, with every
			// prospect's full detail (Alex, 2026-12-08).
			const season =
				focusSeason !== undefined && draftYears.includes(focusSeason)
					? focusSeason
					: firstSeason;
			const { players: classPlayers, statsSeason } = await getSeason(
				listed,
				season,
				draftChances,
				scoutValues,
				gainsToDraft,
				{
					collegeLevel,
					// (The board is the coming draft's: a later class's
					// underclassmen are on it with long odds.)
					shown: season === picksSeason ? shown : new Map(),
				},
			);

			return {
				collegeLevel,
				draftBoard: fantasyDraft ? undefined : await draftBoardView(),
				draftYears,
				fantasyDraft,
				players: classPlayers,
				ratingKeys: RATINGS,
				season,
				statsSeason,
			};
		}
	},
});
