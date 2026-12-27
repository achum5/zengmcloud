import fastDeepEqual from "fast-deep-equal";
import { applyRealTeamInfo } from "../../../common/applyRealTeamInfo.ts";
import { realTeamLooks } from "../../../common/realTeamLooks.ts";
import type {
	LiveGamePlayByPlay,
	LookBefore,
	RealTeamInfo,
	ReplayLooks,
	Team,
	TeamSeason,
} from "../../../common/types.ts";
import { DEFAULT_TEAM_COLORS } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { venueName } from "../game/replayLooks.ts";
import { getMetaAttribute } from "../../db/metaAttributes.ts";
import {
	applyRealNational,
	applyRealAllStar,
	applyRealTrophy,
	applyRealLeagueLogos,
	applyRealLeagueNames,
	lookPictureIds,
	prunePictures,
	putRealLooks,
	seasonPictureIds,
} from "../../util/courtPictures.ts";
import g from "../../util/g.ts";
import { applyRealGear } from "../../util/realGear.ts";
import { applyRealBalls } from "../../util/realBall.ts";
import { applyRealTrophyShapes } from "../../util/realTrophyShapes.ts";
import { applyRealShoes } from "../../util/realShoes.ts";
import { toUI } from "../../util/toUI.ts";
import {
	realPictureIds,
	uploadedCourt,
	uploadedSkins,
} from "../../util/replayRealLooks.ts";
import { firstRow } from "../../util/looksBefore.ts";
import { realFranchise, realTeamThen } from "../realRosters/realTeamLineage.ts";
import { getTeamInfoCache } from "../team/getTeamInfoCache.ts";
import setGameAttributes from "./setGameAttributes.ts";
import updateMeta from "./updateMeta.ts";

// GLOBAL SETTINGS' REAL TEAM INFO PUT ON THIS LEAGUE, NOW (League Settings'
// button - see RealTeamInfoApply), for every season it has: each team it
// lists as it has it today - its city, name, abbreviation, colors and logo
// (applyRealTeamInfo) and its look, its jerseys, court and score bug
// (realTeamLooks) - each season the league has played as it has the team
// that season, and each saved replay as it has the teams that season, and
// the national networks it lists. (The seasons still to come get theirs as
// each starts - see newPhasePreseason.) Otherwise a league made keeps what
// it was made with.

// How many of the league's teams the file lists.
export const realTeamInfoListed = async (): Promise<number> => {
	const info = await getMetaAttribute("realTeamInfo");
	if (!info) {
		return 0;
	}
	const teams = await idb.cache.teams.getAll();
	return teams.filter((t) => t.srID !== undefined && info[t.srID]).length;
};

// What Team Info names a team (see applyRealTeamInfo); a season's row keeps
// its own population, as it was that season.
const NAMED = [
	"region",
	"name",
	"abbrev",
	"colors",
	"jersey",
	"imgURL",
	"imgURLSmall",
] as const;
type Named = Partial<Pick<Team, (typeof NAMED)[number]>>;

// Each in `to` set to `from`'s - gone where `from` has none. Whether any
// changed.
const copyNamed = (from: Named, to: Named) => {
	let changed = false;
	for (const key of NAMED) {
		if (!fastDeepEqual(from[key], to[key])) {
			if (from[key] === undefined) {
				delete to[key];
			} else {
				(to as any)[key] = from[key];
			}
			changed = true;
		}
	}
	return changed;
};

// Named as Team Info has `srID` in `season`, in place. Whether it changed.
const nameThen = (
	row: Named,
	info: RealTeamInfo,
	srID: string,
	season: number,
) => {
	const named: Named = {};
	copyNamed(row, named);
	applyRealTeamInfo(named, info, season, { srIDOverride: srID });
	return copyNamed(named, row);
};

// WHICH OF TEAM INFO'S TEAMS A TEAM WAS IN A PAST SEASON, by the
// abbreviation the league had for it then, the game's own or Team Info's: the
// real team its franchise was that season (a Seattle season of today's
// Oklahoma City is Team Info's Seattle, not Oklahoma City named back over
// it, and a Washington one of 1980 the Bullets) - or its own, or another Team
// Info lists under it. A team the league renamed is its own, if Team Info has
// it as itself by then; otherwise nothing.
export const srIDThen = (
	info: RealTeamInfo,
	srID: string,
	abbrev: string | undefined,
	season: number,
	abbrevs = new Map<string, string | undefined>(),
): string | undefined => {
	const abbrevOf = (id: string) => {
		const key = `${id} ${season}`;
		if (!abbrevs.has(key)) {
			const named: Named = {};
			applyRealTeamInfo(named, info, season, { srIDOverride: id });
			abbrevs.set(key, named.abbrev);
		}
		return abbrevs.get(key);
	};
	if (abbrev === undefined) {
		return srID;
	}
	const real = realTeamThen(srID, season);
	if (
		real &&
		info[real.srID] &&
		(real.abbrev === abbrev || abbrevOf(real.srID) === abbrev)
	) {
		return real.srID;
	}
	if (abbrevOf(srID) === abbrev) {
		return srID;
	}
	for (const id of Object.keys(info)) {
		if (abbrevOf(id) === abbrev) {
			return id;
		}
	}
	const listed = Object.keys(info[srID]?.seasons ?? {}).map(Number);
	return listed.length === 0 || listed.some((x) => x <= season)
		? srID
		: undefined;
};

// The floor, uniforms, team score bug and banners' style Team Info has
// `srID` in `season` (see realLooks), their pictures kept - and what its
// building was called.
const realLooksThen = async (
	info: RealTeamInfo,
	srID: string,
	season: number,
): Promise<NonNullable<TeamSeason["realLooks"]>> => {
	const out: NonNullable<TeamSeason["realLooks"]> = {};
	const looks = realTeamLooks(info, srID, season);
	if (looks) {
		await putRealLooks(out, looks);
	}
	const named: Pick<Team, "venue"> = {};
	applyRealTeamInfo(named, info, season, { srIDOverride: srID });
	if (named.venue) {
		out.venue = venueName(named.venue);
	}
	out.teamInfo = true;
	return out;
};

// A past season's row given the season's look, in place. Whether it changed.
const putSeasonLooks = async (
	ts: TeamSeason,
	info: RealTeamInfo,
	srID: string,
) => {
	const realLooks = await realLooksThen(info, srID, ts.season);
	if (fastDeepEqual(realLooks, ts.realLooks)) {
		return false;
	}
	ts.realLooks = realLooks;
	return true;
};

// A team's first row given the looks its franchise (`srID` today) wore before
// it (see looksBefore.ts), in place. Whether it changed.
const putLooksBefore = async (
	ts: TeamSeason,
	info: RealTeamInfo,
	srID: string,
) => {
	const seasons = new Set<number>();
	for (const was of realFranchise(srID)) {
		seasons.add(was.from);
		for (const x of Object.keys(info[was.srID]?.seasons ?? {})) {
			seasons.add(Number.parseInt(x));
		}
	}
	const looks: LookBefore[] = [];
	for (const season of [...seasons].sort((a, b) => a - b)) {
		const real =
			season < ts.season ? realTeamThen(srID, season)?.srID : undefined;
		if (real === undefined || !info[real]) {
			continue;
		}
		const named: Named = {};
		applyRealTeamInfo(named, info, season, { srIDOverride: real });
		if (!named.colors) {
			continue;
		}
		const worn: Pick<LookBefore, "jerseySkins"> = {};
		const jerseySkins = realTeamLooks(info, real, season)?.jerseySkins;
		if (jerseySkins) {
			await putRealLooks(worn, { jerseySkins });
		}
		const look: LookBefore = {
			season,
			colors: named.colors,
			...(named.jersey ? { jersey: named.jersey } : {}),
			...worn,
		};
		// (Only where it changes.)
		if (!fastDeepEqual({ ...looks.at(-1), season }, look)) {
			looks.push(look);
		}
	}
	const next = looks.length > 0 ? looks : undefined;
	if (fastDeepEqual(next, ts.looksBefore)) {
		return false;
	}
	if (next) {
		ts.looksBefore = next;
	} else {
		delete ts.looksBefore;
	}
	return true;
};

// A NEW LEAGUE'S SEASONS GONE BY in the looks they were played in: those it
// was made with rows for, and those before them its players were in. (Its
// teams today, and what each season is called, are put on as it is made - see
// createStream.ts.)
export const putPastLooks = async (info: RealTeamInfo) => {
	const season = g.get("season");
	const abbrevs = new Map<string, string | undefined>();
	for (const t of await idb.cache.teams.getAll()) {
		if (t.srID === undefined || !info[t.srID]) {
			continue;
		}
		const rows = await idb.merged.teamSeasons.getAll({ tid: t.tid });
		const first = firstRow(rows);
		for (const ts of rows) {
			let changed = false;
			if (ts.season < season) {
				const srID = srIDThen(info, t.srID, ts.abbrev, ts.season, abbrevs);
				if (srID !== undefined) {
					changed = await putSeasonLooks(ts, info, srID);
				}
			}
			if (ts === first) {
				changed = (await putLooksBefore(ts, info, t.srID)) || changed;
			}
			if (changed) {
				await idb.cache.teamSeasons.put(ts);
			}
		}
	}
};

// A title's banner as the team was that season (see takeArenaLooks).
const bannerLook = (ts: TeamSeason | undefined, t: Team | undefined) => {
	const imgURL = ts?.imgURL || ts?.imgURLSmall || t?.imgURL || t?.imgURLSmall;
	return {
		colors: ts?.colors ?? t?.colors ?? DEFAULT_TEAM_COLORS,
		...(imgURL ? { imgURL } : {}),
	};
};

// What it changed: teams, and saved replays.
export const applyRealTeamInfoNow = async (): Promise<{
	teams: number;
	replays: number;
}> => {
	const info = await getMetaAttribute("realTeamInfo");
	if (!info) {
		return { teams: 0, replays: 0 };
	}
	const season = g.get("season");
	const teams = await idb.cache.teams.getAll();
	const listed = teams.filter(
		(t): t is Team & { srID: string } => t.srID !== undefined && !!info[t.srID],
	);
	const byTid = new Map(listed.map((t) => [t.tid, t]));
	const abbrevs = new Map<string, string | undefined>();

	// The pictures that may no longer be shown (let go at the end), and those
	// past seasons and saved replays still show.
	const before = new Set<string>();
	const used = new Set<string>();
	for (const t of teams) {
		for (const id of lookPictureIds(t)) {
			before.add(id);
		}
	}

	// The teams, as they are today.
	let changedTeams = 0;
	for (const t of listed) {
		const was = structuredClone(t);
		applyRealTeamInfo(t, info, season);
		if (t.imgURLSmall === "") {
			delete t.imgURLSmall;
		}
		const looks = realTeamLooks(info, t.srID, season);
		if (looks) {
			await putRealLooks(t, looks);
		}
		if (!fastDeepEqual(was, t)) {
			await idb.cache.teams.put(t);
			changedTeams += 1;
		}
	}

	// Every season's row: this season's as the team is now, each other as
	// Team Info has the team that season - its floor and uniforms too, for
	// that season's replays saved before replays kept their own (see
	// realLooks). A few small rows, where writing the looks into every such
	// replay was thousands of whole replays to upload in a shared league.
	const rowsByTid = new Map<number, Map<number, TeamSeason>>();
	for (const t of listed) {
		const rows = await idb.merged.teamSeasons.getAll({ tid: t.tid });
		const first = firstRow(rows);
		const bySeason = new Map<number, TeamSeason>();
		for (const ts of rows) {
			bySeason.set(ts.season, ts);
			for (const id of seasonPictureIds(ts)) {
				before.add(id);
			}
			let changed = false;
			if (ts.season === season) {
				changed = copyNamed(t, ts);
				if (ts.pop !== t.pop) {
					ts.pop = t.pop;
					changed = true;
				}
				// (This season's replays keep their own looks.)
				if (ts.realLooks) {
					delete ts.realLooks;
					changed = true;
				}
			} else {
				const srID = srIDThen(info, t.srID, ts.abbrev, ts.season, abbrevs);
				if (srID !== undefined) {
					changed = nameThen(ts, info, srID, ts.season);
					changed = (await putSeasonLooks(ts, info, srID)) || changed;
				}
			}
			if (ts === first) {
				changed = (await putLooksBefore(ts, info, t.srID)) || changed;
			}
			for (const id of seasonPictureIds(ts)) {
				used.add(id);
			}
			if (changed) {
				await idb.cache.teamSeasons.put(ts);
			}
		}
		rowsByTid.set(t.tid, bySeason);
	}

	// Every saved replay: the teams as Team Info has them its season.
	let changedReplays = 0;
	// (The cache's first: heldTillSaved in db/Cache.ts.)
	const gids = new Set<number>([
		...(await idb.cache.liveGamePlayByPlay.getAll()).map((row) => row.gid),
		...((await idb.league.getAllKeys("liveGamePlayByPlay")) as number[]),
	]);
	for (const gid of gids) {
		const row: LiveGamePlayByPlay | undefined =
			(await idb.cache.liveGamePlayByPlay.get(gid)) ??
			(await (idb.league as any).get("liveGamePlayByPlay", gid));
		if (!row) {
			continue;
		}
		// (Saved before replays kept their looks: as its season's rows have
		// the teams, above.)
		if (!row.looks) {
			continue;
		}
		const lookTeams: ReplayLooks["teams"] = {};
		for (const [key, look] of Object.entries(row.looks.teams)) {
			for (const id of lookPictureIds(look)) {
				before.add(id);
			}
			const t = byTid.get(Number(key));
			const srID =
				t && srIDThen(info, t.srID, look.abbrev, row.season, abbrevs);
			let next = look;
			if (srID !== undefined) {
				next = structuredClone(look);
				nameThen(next, info, srID, row.season);
				const looks = realTeamLooks(info, srID, row.season);
				// (But a picture someone uploaded for it stays - see
				// replayRealLooks.ts.)
				const ids = realPictureIds([
					...(rowsByTid.get(Number(key))?.values() ?? []),
				]);
				const court =
					looks?.court && !uploadedCourt(look.court, ids)
						? looks.court
						: undefined;
				const jerseySkins =
					looks?.jerseySkins && !uploadedSkins(look.jerseySkins, ids)
						? looks.jerseySkins
						: undefined;
				if (court || jerseySkins) {
					await putRealLooks(next, {
						...(court ? { court } : {}),
						...(jerseySkins ? { jerseySkins } : {}),
					});
				}
			}
			lookTeams[Number(key)] = next;
			for (const id of lookPictureIds(next)) {
				used.add(id);
			}
		}
		if (fastDeepEqual(lookTeams, row.looks.teams)) {
			continue;
		}
		let arena = row.looks.arena;
		// Its banners as the home team was each title season.
		if (arena && arena.titles.length > 0) {
			const game = (await idb.merged.games.getAll({ gids: [gid] }))[0];
			const homeTid = game?.teams[0]?.tid;
			const rows = homeTid === undefined ? undefined : rowsByTid.get(homeTid);
			if (rows) {
				arena = {
					...arena,
					titleLooks: arena.titles.map((s) =>
						bannerLook(rows.get(s), byTid.get(homeTid!)),
					),
				};
			}
		}
		await idb.cache.liveGamePlayByPlay.put({
			...row,
			looks: {
				...row.looks,
				teams: lookTeams,
				...(arena ? { arena } : {}),
			},
		});
		changedReplays += 1;
	}

	await prunePictures(before, { replaysShow: used });

	await applyRealNational(
		await getMetaAttribute("realNational"),
		(x) => setGameAttributes(x),
		{ again: true },
	);
	await applyRealTrophy(await getMetaAttribute("realTrophy"), (x) =>
		setGameAttributes(x),
	);
	await applyRealAllStar(await getMetaAttribute("realAllStar"), (x) =>
		setGameAttributes(x),
	);
	await applyRealLeagueLogos(await getMetaAttribute("realLeagueLogos"), (x) =>
		setGameAttributes(x),
	);
	await applyRealLeagueNames(await getMetaAttribute("realLeagueNames"), (x) =>
		setGameAttributes(x),
	);
	await applyRealShoes(await getMetaAttribute("realShoes"), (x) =>
		setGameAttributes(x),
	);
	await applyRealGear(await getMetaAttribute("realGear"), (x) =>
		setGameAttributes(x),
	);
	await applyRealTrophyShapes(await getMetaAttribute("realTrophyShapes"), (x) =>
		setGameAttributes(x),
	);
	await applyRealBalls(await getMetaAttribute("realBall"), (x) =>
		setGameAttributes(x),
	);
	await setGameAttributes({ teamInfoCache: getTeamInfoCache(teams) });
	await updateMeta();
	await toUI("realtimeUpdate", [["team", "gameAttributes"]]);
	return { teams: changedTeams, replays: changedReplays };
};
