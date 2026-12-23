import { idb } from "../db/index.ts";
import { resolveCourt, withDecals } from "./courtPictures.ts";
import { confDecals } from "./confMarks.ts";
import g from "./g.ts";
import { teamLookThen } from "./realLooksThen.ts";

// A team as it looked in a season: its colors, logo, floor and uniforms -
// what its games that season have it in (see teamLookThen), for everything
// else that shows it: a press conference, a draft pick's scene, its day.
export const teamThen = async (tid: number, season: number) => {
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		return undefined;
	}
	const rows = await idb.merged.teamSeasons.getAll({ tid: t.tid });
	const then = rows.find((ts) => ts.season === season);
	const { court, jerseySkins, gear } = teamLookThen({
		team: t,
		row: then,
		rows,
		season,
		currentSeason: g.get("season"),
	});
	return {
		tid: t.tid,
		abbrev: then?.abbrev ?? t.abbrev,
		region: then?.region ?? t.region,
		name: then?.name ?? t.name,
		colors: then?.colors ?? t.colors,
		jersey: then?.jersey ?? t.jersey,
		imgURL: then?.imgURL ?? t.imgURL,
		imgURLSmall: then?.imgURLSmall ?? t.imgURLSmall,
		jerseySkins,
		...(gear ? { gear } : {}),
		// (Its own court, or its stock floor - see stockCourts - with its
		// uploaded pictures filled in, to draw.)
		// (A school's, its conference's marks that season painted on - see
		// confMarks.ts.)
		court: await withConfMarks(await resolveCourt(court), tid, season),
	};
};

const withConfMarks = async (
	court: Awaited<ReturnType<typeof resolveCourt>>,
	tid: number,
	season: number,
) =>
	court?.confSlots
		? withDecals(court, await confDecals(court, { season, teams: [{ tid }] }))
		: court;
