import { DEFAULT_JERSEY, DEFAULT_TEAM_COLORS } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import {
	ALL_STAR_GAME_ABBREV,
	ALL_STAR_GAME_TIDS,
	isAllStarTid,
} from "../../common/specialGames.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import type { LookBefore } from "../../common/types.ts";
import { lookBefore } from "./looksBefore.ts";

export const getTeamInfoBySeason = async (tid: number, season: number) => {
	// Belt and braces: the types say number, but callers feed this from loosely
	// typed player.formatAll rows, and an undefined here becomes an invalid
	// IndexedDB key - a DataError that takes down the whole view instead of one
	// lookup. No team info is the honest answer for a key that cannot exist.
	if (!Number.isFinite(tid) || !Number.isFinite(season)) {
		return;
	}
	if (isAllStarTid(tid)) {
		return {
			abbrev: ALL_STAR_GAME_ABBREV,
			colors: DEFAULT_TEAM_COLORS,
			jersey: DEFAULT_JERSEY,
			name: tid === ALL_STAR_GAME_TIDS[0] ? "1" : "2",
			region: "All-Stars",
		};
	}

	// A school on the college level (its games are saved as pro games, with
	// the school's tid): as it is now.
	if (isSchoolTid(tid)) {
		const s = await idb.cache.schools.get(sidOfTid(tid));
		if (!s) {
			return;
		}
		return {
			abbrev: s.abbrev,
			colors: s.colors ?? DEFAULT_TEAM_COLORS,
			imgURL: schoolLogo(s),
			imgURLSmall: s.imgURLSmall,
			jersey: undefined as string | undefined,
			name: s.name,
			region: s.region,
		};
	}

	let ts:
		| {
				abbrev: string;
				colors: [string, string, string];
				imgURL?: string;
				imgURLSmall?: string;
				jersey?: string;
				name: string;
				region: string;
				season?: number;
				looksBefore?: LookBefore[];
		  }
		| undefined = await idb.merged.teamSeasons.getByTidSeason(tid, season);
	if (!ts) {
		// No team season entry for the requested season... is there an older one, somehow? If so, use the latest one before the requested season. If not, use the first we find (it is the oldest existing one, so assume that applies).
		for await (const cursor of idb.league
			.transaction("teamSeasons")
			.store.index("tid, season")
			.iterate(IDBKeyRange.bound([tid, -Infinity], [tid, Infinity]))) {
			if (cursor.value.season > season && ts) {
				break;
			}
			ts = cursor.value;
		}
	}
	if (!ts) {
		ts = await idb.cache.teams.get(tid);
	}

	if (ts) {
		// (Before the league began: in its colors then.)
		const before =
			ts.season === undefined
				? undefined
				: lookBefore({ ...ts, season: ts.season }, season);
		return {
			abbrev: ts.abbrev,
			colors: before?.colors ?? ts.colors ?? DEFAULT_TEAM_COLORS,
			// The logo AS IT WAS that season, same as the colors - a franchise that
			// has since rebranded had a different mark then.
			imgURL: ts.imgURL,
			imgURLSmall: ts.imgURLSmall,
			jersey: before ? before.jersey : ts.jersey,
			name: ts.name,
			region: ts.region,
		};
	}

	// Could be an invalid tid, like PLAYER.TOT or PLAYER.DOES_NOT_EXIST
};

// Make one instance of this per season
export class CacheTeamInfoSeason {
	cache = new Map<number, Awaited<ReturnType<typeof getTeamInfoBySeason>>>();
	season: number;

	constructor(season: number) {
		this.season = season;
	}

	async get(tid: number) {
		if (this.cache.has(tid)) {
			return this.cache.get(tid);
		}

		const info = await getTeamInfoBySeason(tid, this.season);
		this.cache.set(tid, info);
		return info;
	}
}
