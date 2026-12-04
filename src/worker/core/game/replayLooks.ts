import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { DEFAULT_TEAM_COLORS } from "../../../common/constants.ts";
import type { ArenaLooks, ReplayLooks } from "../../../common/types.ts";
import { courtOf } from "../../../common/stockCourts.ts";
import { hurtsOf } from "../../../common/hurtGear.ts";
import { cleanPlayerGear } from "../../../common/playerGear.ts";
import { realGearFor } from "../../../common/realGear.ts";
import { realShoeFor } from "../../../common/realShoes.ts";

// The home team's building for a game in `season` (see ArenaLooks): its
// capacity and the team's hype that season, the titles it won before it, and
// the numbers it had retired by then. Cosmetic, like the rest: undefined when there's no real
// home team (an All-Star side), or nothing can be read.
export const takeArenaLooks = async (
	tid: number,
	season: number,
): Promise<ArenaLooks | undefined> => {
	if (tid < 0) {
		return undefined;
	}
	try {
		const looks: ArenaLooks = { titles: [], retired: [] };
		const teamSeasons = await idb.merged.teamSeasons.getAll({ tid });
		const t = await idb.cache.teams.get(tid);
		// Each title's banner as the team was that season (see the team
		// history page's).
		const won: {
			season: number;
			colors: [string, string, string];
			imgURL?: string;
		}[] = [];
		for (const ts of teamSeasons) {
			if (ts.season === season) {
				looks.capacity = ts.stadiumCapacity;
				if (typeof ts.hype === "number" && Number.isFinite(ts.hype)) {
					looks.hype = Math.round(ts.hype * 1000) / 1000;
				}
			} else if (
				ts.season < season &&
				ts.playoffRoundsWon >= 0 &&
				ts.playoffRoundsWon === g.get("numGamesPlayoffSeries", ts.season).length
			) {
				const imgURL =
					ts.imgURL || ts.imgURLSmall || t?.imgURL || t?.imgURLSmall;
				won.push({
					season: ts.season,
					colors: ts.colors ?? t?.colors ?? DEFAULT_TEAM_COLORS,
					...(imgURL ? { imgURL } : {}),
				});
			}
		}
		won.sort((a, b) => a.season - b.season);
		looks.titles = won.map((w) => w.season);
		looks.titleLooks = won.map(({ colors, imgURL }) => ({
			colors,
			...(imgURL ? { imgURL } : {}),
		}));
		for (const row of t?.retiredJerseyNumbers ?? []) {
			if (row.seasonRetired > season) {
				continue;
			}
			let name: string | undefined;
			if (row.pid !== undefined) {
				const p = await idb.merged.players.get(row.pid);
				name = p?.lastName || undefined;
			}
			// A number retired for someone who never played here.
			if (name === undefined && row.text && row.text.length <= 14) {
				name = row.text;
			}
			const shown = teamSeasons.find((ts) => ts.season === row.seasonTeamInfo);
			const colors = shown?.colors ?? t?.colors;
			looks.retired.push({
				number: row.number,
				name,
				...(colors ? { colors } : {}),
			});
		}
		return looks;
	} catch {
		return undefined;
	}
};

// How the players and teams in a game look right now, as the game is played -
// saved with its replay so it can be shown that way for good (see
// ReplayLooks). Cosmetic: anything that can't be read is just left out.
export const takeReplayLooks = async (
	tids: number[],
	pids: number[],
): Promise<ReplayLooks> => {
	const looks: ReplayLooks = { players: {}, teams: {} };
	for (const pid of pids) {
		const p = await idb.cache.players.get(pid);
		if (!p) {
			continue;
		}
		const gear = cleanPlayerGear(p.gear);
		const realShoe = realShoeFor(p.realShoes, g.get("season"));
		const hurt =
			__SPORT === "basketball" ? hurtsOf(p, g.get("season")) : undefined;
		const realGear = realGearFor(p.realGear, g.get("season"));
		looks.players[pid] = {
			face: p.face,
			imgURL: p.imgURL || undefined,
			hgt: p.hgt,
			weight: p.weight,
			...(gear ? { gear } : {}),
			...(realShoe !== undefined ? { realShoe } : {}),
			...(hurt ? { hurt } : {}),
			...(realGear ? { realGear } : {}),
			...(p.real !== true && p.srID === undefined
				? { madeUp: true as const }
				: {}),
			...(__SPORT === "basketball"
				? { age: g.get("season") - p.born.year }
				: {}),
		};
	}
	for (const tid of tids) {
		// An All-Star side has no team of its own.
		if (tid < 0) {
			continue;
		}
		const t = await idb.cache.teams.get(tid);
		if (!t) {
			continue;
		}
		looks.teams[tid] = {
			region: t.region,
			name: t.name,
			abbrev: t.abbrev,
			imgURL: t.imgURL,
			colors: t.colors,
			jersey: t.jersey,
			court: __SPORT === "basketball" ? courtOf(t) : t.court,
			jerseySkins: t.jerseySkins,
			...(t.gear ? { gear: t.gear } : {}),
			...(__SPORT === "football"
				? { helmet: t.helmet, stadium: t.stadium }
				: {}),
		};
	}
	// The first team is at home.
	if (tids[0] !== undefined) {
		looks.arena = await takeArenaLooks(tids[0], g.get("season"));
	}
	return looks;
};
