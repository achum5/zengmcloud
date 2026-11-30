import { applyRealTeamInfo } from "../../../common/applyRealTeamInfo.ts";
import { PHASE } from "../../../common/constants.ts";
import { realTeamLooks } from "../../../common/realTeamLooks.ts";
import { idb } from "../../db/index.ts";
import { getMetaAttribute } from "../../db/metaAttributes.ts";
import { actualPhase } from "../../util/actualPhase.ts";
import {
	applyRealNational,
	applyRealTeamLooks,
} from "../../util/courtPictures.ts";
import g from "../../util/g.ts";
import { toUI } from "../../util/toUI.ts";
import { getTeamInfoCache } from "../team/getTeamInfoCache.ts";
import setGameAttributes from "./setGameAttributes.ts";
import updateMeta from "./updateMeta.ts";

// GLOBAL SETTINGS' REAL TEAM INFO PUT ON THIS LEAGUE, NOW (League Settings'
// button - see RealTeamInfoApply): each team it lists as it has it for this
// season - its city, name, abbreviation, colors and logo (applyRealTeamInfo)
// and its look, its jerseys, court and score bug (realTeamLooks) - and the
// national networks it lists. Otherwise a league made keeps what it was made
// with, and what each new season lists.

// How many of the league's teams the file lists.
export const realTeamInfoListed = async (): Promise<number> => {
	const info = await getMetaAttribute("realTeamInfo");
	if (!info) {
		return 0;
	}
	const teams = await idb.cache.teams.getAll();
	return teams.filter((t) => t.srID !== undefined && info[t.srID]).length;
};

// How many teams it changed.
export const applyRealTeamInfoNow = async (): Promise<number> => {
	const info = await getMetaAttribute("realTeamInfo");
	if (!info) {
		return 0;
	}
	const season = g.get("season");
	const teams = await idb.cache.teams.getAll();
	let changed = 0;
	for (const t of teams) {
		if (t.srID === undefined || !info[t.srID]) {
			continue;
		}
		const named = applyRealTeamInfo(t, info, season);
		if (named) {
			if (t.imgURLSmall === "") {
				delete t.imgURLSmall;
			}
			await idb.cache.teams.put(t);
			// This season's too, as editing a team does (see updateTeamInfo) -
			// not once it is in the playoffs.
			const teamSeason =
				actualPhase() < PHASE.PLAYOFFS
					? await idb.cache.teamSeasons.indexGet("teamSeasonsByTidSeason", [
							t.tid,
							season,
						])
					: undefined;
			if (teamSeason) {
				teamSeason.region = t.region;
				teamSeason.name = t.name;
				teamSeason.abbrev = t.abbrev;
				teamSeason.imgURL = t.imgURL;
				teamSeason.imgURLSmall = t.imgURLSmall;
				teamSeason.colors = t.colors;
				teamSeason.jersey = t.jersey;
				teamSeason.pop = t.pop;
				if (!teamSeason.imgURLSmall) {
					delete teamSeason.imgURLSmall;
				}
				await idb.cache.teamSeasons.put(teamSeason);
			}
		}
		const looked = await applyRealTeamLooks(
			t,
			realTeamLooks(info, t.srID, season),
		);
		if (named || looked) {
			changed += 1;
		}
	}
	await applyRealNational(
		await getMetaAttribute("realNational"),
		(x) => setGameAttributes(x),
		{ again: true },
	);
	await setGameAttributes({ teamInfoCache: getTeamInfoCache(teams) });
	await updateMeta();
	await toUI("realtimeUpdate", [["team", "gameAttributes"]]);
	return changed;
};
