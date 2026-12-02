import { idb } from "../db/index.ts";
import { portraitJerseyKey } from "../../common/portraitJerseyKey.ts";
import type { JerseySkinIds } from "../../common/types.ts";

// THE JERSEY PICTURES A PLAYER'S PORTRAIT WEARS, by the look it is drawn in
// (portraitJerseyKey: a team's colors and jersey style - all a face is told).
// A team's look today wears its pictures today (Team Gear's 3D uniforms); a
// look it had in a past season only - before a move or a rebrand - wears that
// season's pictures, if Team Info put them on it (realLooks, see
// realTeamInfoNow.ts; the latest season of that look). A look more than one
// franchise has ever worn is nobody's: its faces keep the plain jersey, never
// another team's picture.
export const portraitJerseys = async (): Promise<
	Record<string, JerseySkinIds>
> => {
	const out: Record<string, JerseySkinIds> = {};
	if (__SPORT !== "basketball") {
		return out;
	}
	const looks = new Map<
		string,
		{
			tids: Set<number>;
			now?: JerseySkinIds;
			then?: { season: number; skins: JerseySkinIds };
		}
	>();
	const lookOf = (key: string) => {
		let look = looks.get(key);
		if (!look) {
			look = { tids: new Set() };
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
		if (t.jerseySkins?.home || t.jerseySkins?.away) {
			look.now = t.jerseySkins;
		}
	}
	for (const t of teams) {
		for (const ts of await idb.merged.teamSeasons.getAll({ tid: t.tid })) {
			// (A season with no jersey style of its own is drawn in the plain
			// one by some pages and the team's by others.)
			const keys = new Set([
				portraitJerseyKey(ts.colors, ts.jersey),
				portraitJerseyKey(ts.colors, ts.jersey ?? t.jersey),
			]);
			for (const key of keys) {
				if (key === undefined) {
					continue;
				}
				const look = lookOf(key);
				look.tids.add(t.tid);
				const skins = ts.realLooks?.jerseySkins;
				if (
					(skins?.home || skins?.away) &&
					(!look.then || ts.season > look.then.season)
				) {
					look.then = { season: ts.season, skins: skins! };
				}
			}
		}
	}
	for (const [key, look] of looks) {
		const skins = look.now ?? look.then?.skins;
		if (look.tids.size === 1 && skins) {
			out[key] = skins;
		}
	}
	return out;
};
