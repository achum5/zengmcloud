import { PHASE, PLAYER } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import type { Player } from "../../common/types.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { last } from "../../common/utils.ts";
import { defineView } from "../util/defineView.ts";
import { player } from "../core/index.ts";
import {
	isCommitted,
	projectCollegeProspects,
} from "../core/collegeLevel/draftClass.ts";
import { gainsBetween, ovrNow } from "../core/collegeLevel/setup.ts";
import { boardValueOf } from "../core/collegeLevel/declare.ts";
import { schoolTid } from "../../common/college.ts";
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
	};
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
// "37 (41)", as a pro league lists its prospects at their draft's ratings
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

const getSeason = async (
	playersAll: Player[],
	season: number,
	draftChances: Map<number, number>,
	// With a college level: each one's value as the scouts rate him now, the
	// order of the draft board his odds and projected pick come from
	// (collegeLevel/declare.ts).
	scoutValues?: Map<number, number>,
	// With a college level: each one's ovr growth to his draft (ovrGainToDraft).
	gainsToDraft?: Map<number, number>,
) => {
	const playersAllFiltered = playersAll.filter((p) => p.draft.year === season);
	const schools = new Map(playersAllFiltered.map((p) => [p.pid, schoolOf(p)]));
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
		],
		ratings: ["ovr", "pot", "skills", "pos"],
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
			};
		}),
	);

	return {
		players: players2,
		season,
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
				? players
						.filter((p) => !isCommitted(p))
						.map((p) => asNow(p, p.draft.year))
				: [...players];
			// Each underclassman's chance of being in the coming draft.
			let draftChances = new Map<number, number>();
			let scoutValues: Map<number, number> | undefined;
			let gainsToDraft: Map<number, number> | undefined;
			if (collegeLevel) {
				const season = g.get("season");
				gainsToDraft = new Map(
					players.map((p) => [p.pid, ovrGainToDraft(p, p.draft.year, season)]),
				);
				const projected = await projectCollegeProspects();
				draftChances = projected.chances;
				const scoutValue = await boardValueOf("scouts");
				scoutValues = new Map(players.map((p) => [p.pid, scoutValue(p)]));
				for (const [draftYear, collegePlayers] of projected.classes) {
					if (draftYear < firstSeason) {
						continue;
					}
					for (const p of collegePlayers) {
						scoutValues.set(p.pid, scoutValue(p));
						gainsToDraft.set(p.pid, ovrGainToDraft(p, draftYear, season));
						listed.push(asNow(p, draftYear));
					}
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

			const seasons: Awaited<ReturnType<typeof getSeason>>[] = [];
			for (const season of draftYears) {
				seasons.push(
					await getSeason(
						listed,
						season,
						draftChances,
						scoutValues,
						gainsToDraft,
					),
				);
			}

			return {
				collegeLevel,
				fantasyDraft,
				focusSeason,
				seasons,
			};
		}
	},
});
