import fastDeepEqual from "fast-deep-equal";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { portraitJerseyKey } from "../../common/portraitJerseyKey.ts";
import type { JerseySkinIds, TeamSeason } from "../../common/types.ts";
import { realLooksThen } from "./realLooksThen.ts";

// THE JERSEY PICTURES A PLAYER'S PORTRAIT WEARS, by the look it is drawn in
// (portraitJerseyKey: a team's colors and jersey style - all a face is told)
// and, on a page about a past season, that season too. A team's look today
// wears its pictures today (Team Gear's 3D uniforms); a look it had in a
// past season only - before a move or a rebrand - wears that season's
// pictures, if Team Info put them on it (realLooks, see realTeamInfoNow.ts;
// the latest season of that look). And a face of a past season wears what
// the team wore that season (see realLooksThen) - a 2005 Celtic in the 2005
// Celtics' jersey, not today's. A look more than one franchise has ever worn
// is nobody's: its faces keep the plain jersey, never another team's
// picture.
export type PortraitJerseys = {
	// Each set of pictures worn, once.
	skins: JerseySkinIds[];
	// By look key, and by `${key}@${season}` where that season's differ from
	// the key's own: an index into skins.
	byKey: Record<string, number>;
};

export const portraitJerseys = async (): Promise<PortraitJerseys> => {
	const out: PortraitJerseys = { skins: [], byKey: {} };
	if (__SPORT !== "basketball") {
		return out;
	}
	const current = g.get("season");
	const has = (skins: JerseySkinIds | undefined): skins is JerseySkinIds =>
		!!(skins?.home || skins?.away);
	const looks = new Map<
		string,
		{
			tids: Set<number>;
			now?: JerseySkinIds;
			then?: { season: number; skins: JerseySkinIds };
			// What it wore each season it was worn.
			seasons: Map<number, JerseySkinIds>;
		}
	>();
	const lookOf = (key: string) => {
		let look = looks.get(key);
		if (!look) {
			look = { tids: new Set(), seasons: new Map() };
			looks.set(key, look);
		}
		return look;
	};
	const teams = await idb.cache.teams.getAll();
	for (const t of teams) {
		const key = portraitJerseyKey(t.colors, t.jersey);
		if (key === undefined) {
			continue;
		}
		const look = lookOf(key);
		look.tids.add(t.tid);
		if (has(t.jerseySkins)) {
			look.now = t.jerseySkins;
		}
	}
	for (const t of teams) {
		const rows: TeamSeason[] = await idb.merged.teamSeasons.getAll({
			tid: t.tid,
		});
		for (const ts of rows) {
			// (A season with no jersey style of its own is drawn in the plain
			// one by some pages and the team's by others.)
			const keys = new Set([
				portraitJerseyKey(ts.colors, ts.jersey),
				portraitJerseyKey(ts.colors, ts.jersey ?? t.jersey),
			]);
			// What it wore that season: as the 3D game of that season dresses
			// it (see liveGame.ts) - kept from then, or (in today's look)
			// today's.
			const then =
				ts.season < current
					? realLooksThen(rows, ts.season)?.jerseySkins
					: undefined;
			for (const key of keys) {
				if (key === undefined) {
					continue;
				}
				const look = lookOf(key);
				look.tids.add(t.tid);
				const wore = has(then)
					? then
					: key === portraitJerseyKey(t.colors, t.jersey)
						? t.jerseySkins
						: undefined;
				if (has(wore)) {
					look.seasons.set(ts.season, wore);
				}
				const skins = ts.realLooks?.jerseySkins;
				if (has(skins) && (!look.then || ts.season > look.then.season)) {
					look.then = { season: ts.season, skins };
				}
			}
		}
	}
	const indexOf = (skins: JerseySkinIds) => {
		let i = out.skins.findIndex((x) => fastDeepEqual(x, skins));
		if (i < 0) {
			i = out.skins.push(skins) - 1;
		}
		return i;
	};
	for (const [key, look] of looks) {
		if (look.tids.size !== 1) {
			continue;
		}
		const skins = look.now ?? look.then?.skins;
		if (skins) {
			out.byKey[key] = indexOf(skins);
		}
		for (const [season, wore] of look.seasons) {
			if (!fastDeepEqual(wore, skins)) {
				out.byKey[`${key}@${season}`] = indexOf(wore);
			}
		}
	}
	return out;
};
