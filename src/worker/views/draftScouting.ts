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
import { ovrAtDraft } from "../core/collegeLevel/setup.ts";
import { schoolTid } from "../../common/college.ts";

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

// A college player as Draft Scouting shows him in a class: his ratings as
// of that draft, as a made-up prospect's are, his ovr grown by what a player
// his age gains in the seasons between (no further than his pot).
const atDraft = (p: Player, draftYear: number): Player => {
	const ratings = p.ratings.map((row) => ({ ...row }));
	const row = last(ratings);
	row.ovr = Math.min(
		Math.max(row.ovr, row.pot),
		ovrAtDraft(row.ovr, p.born.year, row.season, draftYear),
	);
	return { ...p, ratings, draft: { ...p.draft, year: draftYear } };
};

const getSeason = async (playersAll: Player[], season: number) => {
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
	players.sort((a, b) => b.valueFuzz - a.valueFuzz);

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
				pot: ratings.pot,
				skills: ratings.skills,
				pos: ratings.pos,
				rank: i + 1,
				school: schools.get(pa.pid),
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
	load: async ({ updateEvents }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("playerMovement") ||
			updateEvents.has("newPhase")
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

			// With a college level, the college players (and committed high
			// schoolers) expected to leave school for each class are listed
			// with it before they declare, their draft year set for this page's
			// copy only.
			const collegeLevel = g.get("collegeLevel") && !fantasyDraft;
			const listed = collegeLevel
				? players.filter((p) => !isCommitted(p))
				: [...players];
			if (collegeLevel) {
				for (const [
					draftYear,
					collegePlayers,
				] of await projectCollegeProspects()) {
					if (draftYear < firstSeason) {
						continue;
					}
					for (const p of collegePlayers) {
						listed.push(atDraft(p, draftYear));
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
				seasons.push(await getSeason(listed, season));
			}

			return {
				collegeLevel,
				fantasyDraft,
				seasons,
			};
		}
	},
});
