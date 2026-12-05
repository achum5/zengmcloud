import { collegeDayDate, schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { g } from "../util/index.ts";
import { idb } from "../db/index.ts";
import {
	getSchoolGames,
	getSchools,
	getSchoolSeasons as getSchoolSeasonsFor,
} from "../core/collegeLevel/read.ts";

// A school on the pro schedule page: its games to come and its results, in
// the shape of pro games, each side named by its branding (the page looks
// pro teams up by tid).
export const schoolSchedule = async (tid: number, season: number) => {
	const sid = sidOfTid(tid);
	const schools = await getSchools();
	const polls = g.get("schoolPolls");
	const ranks = new Map<number, number>();
	if (polls?.season === season && polls.weeks.length > 0) {
		for (const [i, sid2] of polls.weeks.at(-1)!.sids.entries()) {
			ranks.set(sid2, i + 1);
		}
	}
	const branding = (sid2: number) => {
		const s = schools.get(sid2);
		return {
			region: s?.region ?? "",
			name: s?.name ?? "",
			abbrev: s?.abbrev ?? "",
			imgURL: s ? schoolLogo(s) : undefined,
			colors: s?.colors,
		};
	};

	// (College games are saved as pro games, each side's record after it
	// kept as a pro game keeps it.)
	const games = await getSchoolGames(sid, season);
	const completed = games.map((game) => ({
		...game,
		teams: game.teams.map((t) => ({
			...t,
			branding: branding(sidOfTid(t.tid)),
		})),
	}));
	completed.reverse();

	const upcoming = [];
	if (season === g.get("season")) {
		const seasonRecords = new Map(
			(await getSchoolSeasonsFor(season)).map((ss) => [sidOfTid(ss.tid), ss]),
		);
		const scheduled = (await idb.cache.collegeSchedule.getAll())
			.filter((game) => game.homeSid === sid || game.awaySid === sid)
			.sort((a, b) => a.day - b.day || a.gid - b.gid);
		for (const game of scheduled) {
			upcoming.push({
				gid: game.gid,
				day: game.day,
				date: collegeDayDate(season, game.day),
				season,
				teams: [game.homeSid, game.awaySid].map((sid2) => ({
					tid: schoolTid(sid2),
					won: seasonRecords.get(sid2)?.won ?? 0,
					lost: seasonRecords.get(sid2)?.lost ?? 0,
					rank: ranks.get(sid2),
					branding: branding(sid2),
				})),
			});
		}
	}

	return { completed, upcoming };
};
