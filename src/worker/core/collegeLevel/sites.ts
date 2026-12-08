import { sidOfTid } from "../../../common/college.ts";
import {
	type CollegePlayoffSeries,
	collegeEventSlot,
	REGIONS_DOWN,
} from "../../../common/collegePlayoffSeries.ts";
import {
	confTourneySite,
	eventSite,
	firstWeekendSites,
	milesBetween,
	nationalSitesFor,
	neutralCrowd,
	neutralGameSite,
	type NeutralKind,
} from "../../../common/collegeSites.ts";
import { schoolLocation } from "../../../common/collegeTowns.ts";
import type {
	CollegeScheduleGame,
	School,
} from "../../../common/collegeTypes.ts";
import type { GameSite } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { showcaseOf } from "./schedule.ts";

// WHERE EACH COLLEGE GAME ON A NEUTRAL FLOOR IS PLAYED, AND WHO CAME (see
// common/collegeSites.ts): its site picked when the game is made - the
// national tournament's by round (its first weekend's groups of four each
// to the city nearest their top seed), a conference tournament's city, an
// event's - and its crowd, by the round and the two schools.

type Place = { latitude: number; longitude: number };
const placeOfSchool = (s: School | undefined): Place | undefined => {
	const loc = s ? schoolLocation(s) : undefined;
	return loc ? { latitude: loc.latitude, longitude: loc.longitude } : undefined;
};
const placeOfSite = (s: GameSite): Place | undefined =>
	s.latitude !== undefined && s.longitude !== undefined
		? { latitude: s.latitude, longitude: s.longitude }
		: undefined;

// A school's pull on a neutral floor (0..1): its prestige.
const drawOf = (s: School | undefined) =>
	Math.min(1, Math.max(0, (s?.prestige ?? 40) / 100));

// The crowd at this site for these two schools (home side first).
export const crowdAt = async (
	site: GameSite,
	homeTid: number,
	awayTid: number,
	kind: NeutralKind,
	stage: number,
	confTier?: number,
): Promise<GameSite> => {
	const schools = await Promise.all(
		[homeTid, awayTid].map((tid) => idb.cache.schools.get(sidOfTid(tid))),
	);
	const at = placeOfSite(site);
	const miles = schools.map((s) => {
		const p = placeOfSchool(s);
		return p && at ? milesBetween(p, at) : undefined;
	}) as [number | undefined, number | undefined];
	const { att, fans, energy } = neutralCrowd({
		kind,
		stage: Math.min(1, Math.max(0, stage)),
		seats: site.seats,
		draws: [drawOf(schools[0]), drawOf(schools[1])],
		miles,
		...(confTier !== undefined ? { confTier } : {}),
		luck: Math.random(),
	});
	return { ...site, crowd: { att, fans, energy } };
};

// The national tournament's first weekend: each group of four's city (16
// groups: round-of-64 games 2k and 2k+1, second-round game k).
const firstWeekend = async (row: CollegePlayoffSeries) => {
	const season = row.college.season;
	const sites = nationalSitesFor(season, g.get("collegeTourneyNames")).first;
	const first = row.series[1] ?? [];
	const lines = [1, 4, 3, 2];
	const groups = await Promise.all(
		Array.from({ length: 16 }, async (_, k) => {
			const region = REGIONS_DOWN[Math.floor(k / 4)] ?? 0;
			const line = lines[k % 4]!;
			const teams = [first[2 * k], first[2 * k + 1]].flatMap((m) =>
				m ? [m.home, ...(m.away ? [m.away] : [])] : [],
			);
			const top = teams.find((t) => t.seed === line && t.tid >= 0);
			const home = top
				? placeOfSchool(await idb.cache.schools.get(sidOfTid(top.tid)))
				: undefined;
			// Its nights: the bracket's own, where it was drawn with them
			// (each pod its own day), else by region.
			const drawn = row.college.gameNights?.[1]?.[2 * k];
			return {
				line,
				order: region,
				half: (drawn === 0 || drawn === 1
					? drawn
					: region === 0 || region === 3
						? 0
						: 1) as 0 | 1,
				...(home ? { home } : {}),
			};
		}),
	);
	const picked = firstWeekendSites(sites, groups);
	return (k: number) => sites[picked[k]!] ?? sites[k % sites.length];
};

// A conference's tournament city: the file's that season, the file's, or
// the game's pick.
const confSiteOf = async (cid: number | undefined, season: number) => {
	const conf = (g.get("collegeConfs") ?? []).find((c) => c.cid === cid);
	const own = conf?.tourneySites?.[String(season)] ?? conf?.tourneySite;
	if (own) {
		return { site: own, tier: conf?.tier ?? 3 };
	}
	const homes = (await idb.cache.schools.getAll())
		.filter((s) => s.cid === cid)
		.flatMap((s) => {
			const p = placeOfSchool(s);
			return p ? [p] : [];
		});
	return {
		site: confTourneySite(conf?.tier ?? 3, homes, cid ?? 0),
		tier: conf?.tier ?? 3,
	};
};

// A tournament game's site and crowd, once its two teams are known: round
// `r`, game `i` of that round's list. Undefined: played at the better seed's
// home.
export const tournamentSite = async (
	row: CollegePlayoffSeries,
	r: number,
	i: number,
	game: Pick<CollegeScheduleGame, "homeTid" | "awayTid">,
): Promise<GameSite | undefined> => {
	const site = await placeOf(row, r, i, game);
	return site ? { ...site, event: row.college.name } : undefined;
};
// The site as it is on game day `day` there (0 the first): its second day's
// floor, when it has one, from the second day on.
const onDay = (s: GameSite, day: number): GameSite => {
	if (!s.court) {
		return s;
	}
	const { secondDayFloorImageURL, ...court } = s.court;
	return {
		...s,
		court:
			day > 0 && secondDayFloorImageURL !== undefined
				? { ...court, floorImageURL: secondDayFloorImageURL }
				: court,
	};
};
const placeOf = async (
	row: CollegePlayoffSeries,
	r: number,
	i: number,
	game: Pick<CollegeScheduleGame, "homeTid" | "awayTid">,
): Promise<GameSite | undefined> => {
	const info = row.college;
	const numRounds = row.series.length;
	const names = g.get("collegeTourneyNames");
	if (info.kind === "ncaa") {
		const sites = nationalSitesFor(info.season, names);
		if (r === 0) {
			const opening = row.series[0]!.filter((m) => m.away);
			const j = Math.max(0, opening.indexOf(row.series[0]![i]!));
			const list = sites.opening;
			const s =
				list[Math.floor((j * list.length) / Math.max(1, opening.length))];
			return s
				? crowdAt(s, game.homeTid, game.awayTid, "opening", 0)
				: undefined;
		}
		if (r === 1 || r === 2) {
			const cityOf = await firstWeekend(row);
			const s = cityOf(r === 1 ? Math.floor(i / 2) : i);
			return s
				? crowdAt(onDay(s, r - 1), game.homeTid, game.awayTid, "first", r - 1)
				: undefined;
		}
		if (r === 3 || r === 4) {
			const perRegion = Math.max(1, (row.series[r]?.length ?? 4) / 4);
			const region = REGIONS_DOWN[Math.floor(i / perRegion)] ?? 0;
			const s = sites.regional[region] ?? sites.regional[0];
			return s
				? crowdAt(
						onDay(s, r - 3),
						game.homeTid,
						game.awayTid,
						"regional",
						r - 3,
					)
				: undefined;
		}
		return crowdAt(
			sites.final,
			game.homeTid,
			game.awayTid,
			"final",
			r >= numRounds - 1 ? 1 : 0,
		);
	}
	if (info.kind === "nit") {
		const sites = nationalSitesFor(info.season, names);
		return crowdAt(
			sites.second,
			game.homeTid,
			game.awayTid,
			"second",
			r >= numRounds - 1 ? 1 : 0,
		);
	}
	if (info.kind === "confTourney") {
		const { site, tier } = await confSiteOf(info.cid, info.season);
		const from = info.campusRounds ?? 0;
		const stage =
			numRounds - 1 > from ? (r - from) / (numRounds - 1 - from) : 1;
		return crowdAt(site, game.homeTid, game.awayTid, "conf", stage, tier);
	}
	return crowdAt(
		eventSite(collegeEventSlot(row), info.name, names),
		game.homeTid,
		game.awayTid,
		"event",
		numRounds > 1 ? r / (numRounds - 1) : 1,
	);
};

// A neutral regular-season game's (a showcase, a rivalry on a neutral
// floor, a big December game): the pro city nearest halfway between them.
export const regularSite = async (
	game: Pick<CollegeScheduleGame, "homeTid" | "awayTid">,
	sites?: readonly GameSite[],
): Promise<GameSite> => {
	const [home, away] = await Promise.all(
		[game.homeTid, game.awayTid].map((tid) =>
			idb.cache.schools.get(sidOfTid(tid)),
		),
	);
	const s =
		sites && sites.length > 0
			? sites[g.get("season") % sites.length]!
			: neutralGameSite(placeOfSchool(home), placeOfSchool(away), 0);
	return crowdAt(s, game.homeTid, game.awayTid, "game", 0.5);
};

// A game on a neutral floor as it's played: the site it was given, else a
// regular-season one's now (a showcase's city where the file names them),
// else (scheduled by an older version) one by its kind.
export const siteOfGame = async (
	game: Pick<
		CollegeScheduleGame,
		"homeTid" | "awayTid" | "kind" | "day" | "site" | "neutralSite"
	>,
): Promise<GameSite | undefined> => {
	if (!game.neutralSite) {
		return undefined;
	}
	if (game.site?.crowd) {
		return game.site;
	}
	if (game.site) {
		return crowdAt(game.site, game.homeTid, game.awayTid, "game", 0.5);
	}
	if (game.kind === "reg" || game.kind === "conf") {
		const showcase = showcaseOf(
			[sidOfTid(game.homeTid), sidOfTid(game.awayTid)],
			game.day,
			g.get("season"),
		);
		const site = await regularSite(game, showcase?.sites);
		return showcase ? { ...site, event: showcase.name } : site;
	}
	return siteForUnplaced(game);
};

// A game on a neutral floor with no site yet (one scheduled by an older
// version): one now, by its kind.
export const siteForUnplaced = async (
	game: Pick<CollegeScheduleGame, "homeTid" | "awayTid" | "kind">,
): Promise<GameSite> => {
	if (game.kind === "reg" || game.kind === "conf") {
		return regularSite(game);
	}
	const [home, away] = await Promise.all(
		[game.homeTid, game.awayTid].map((tid) =>
			idb.cache.schools.get(sidOfTid(tid)),
		),
	);
	const s = neutralGameSite(placeOfSchool(home), placeOfSchool(away), 0);
	const kind: NeutralKind =
		game.kind === "ncaa"
			? "first"
			: game.kind === "nit"
				? "second"
				: game.kind === "confTourney"
					? "conf"
					: "event";
	return crowdAt(
		kind === "event" ? { ...s, seats: Math.min(s.seats, 8000) } : s,
		game.homeTid,
		game.awayTid,
		kind,
		0.5,
	);
};
