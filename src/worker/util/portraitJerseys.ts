import fastDeepEqual from "fast-deep-equal";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { portraitJerseyKey } from "../../common/portraitJerseyKey.ts";
import type { JerseySkinIds, Team, TeamSeason } from "../../common/types.ts";
import { isSchoolTid } from "../../common/college.ts";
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
// is nobody's by its look alone: its faces keep the plain jersey, never
// another team's picture - unless the face says whose it is (its tid: see
// common/portraitJerseyKey.ts portraitJerseyFor). The college level's schools are teams here too (a
// school's row of the teams store, its seasons' rows), dressed by School
// Info as a pro team is by Team Info.
export type PortraitJerseys = {
	// Each set of pictures worn, once.
	skins: JerseySkinIds[];
	// By look key, and by `${key}@${season}` where that season's differ from
	// the key's own; for a look more than one team wears, by
	// `${key}#${tid}` (and `${key}#${tid}@${season}`) only: an index into
	// skins.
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
	// Each look, by key: what each team that has worn it wore.
	type Wearer = {
		now?: JerseySkinIds;
		then?: { season: number; skins: JerseySkinIds };
		// What it wore each season it was worn.
		seasons: Map<number, JerseySkinIds>;
	};
	const looks = new Map<string, Map<number, Wearer>>();
	const wearerOf = (key: string, tid: number) => {
		const look = looks.getOrInsertComputed(key, () => new Map());
		return look.getOrInsertComputed(tid, () => ({ seasons: new Map() }));
	};
	const teams: Pick<Team, "tid" | "colors" | "jersey" | "jerseySkins">[] = [
		...(await idb.cache.teams.getAll()),
		...(await idb.cache.schools.getAll()),
	];
	for (const t of teams) {
		const key = portraitJerseyKey(t.colors, t.jersey);
		if (key === undefined) {
			continue;
		}
		const wearer = wearerOf(key, t.tid);
		if (has(t.jerseySkins)) {
			wearer.now = t.jerseySkins;
		}
	}
	// (The schools' seasons in one read.)
	const schoolRows = Map.groupBy(
		await idb.merged.teamSeasons.getAll({ allSchools: true }),
		(ts) => ts.tid,
	);
	for (const t of teams) {
		const rows: TeamSeason[] = isSchoolTid(t.tid)
			? (schoolRows.get(t.tid) ?? [])
			: await idb.merged.teamSeasons.getAll({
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
				const wearer = wearerOf(key, t.tid);
				const wore = has(then)
					? then
					: key === portraitJerseyKey(t.colors, t.jersey)
						? t.jerseySkins
						: undefined;
				if (has(wore)) {
					wearer.seasons.set(ts.season, wore);
				}
				const skins = ts.realLooks?.jerseySkins;
				if (has(skins) && (!wearer.then || ts.season > wearer.then.season)) {
					wearer.then = { season: ts.season, skins };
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
		for (const [tid, wearer] of look) {
			// (A look only one team has worn is found by it alone.)
			const at = look.size === 1 ? key : `${key}#${tid}`;
			const skins = wearer.now ?? wearer.then?.skins;
			if (skins) {
				out.byKey[at] = indexOf(skins);
			}
			for (const [season, wore] of wearer.seasons) {
				if (!fastDeepEqual(wore, skins)) {
					out.byKey[`${at}@${season}`] = indexOf(wore);
				}
			}
		}
	}
	return out;
};
