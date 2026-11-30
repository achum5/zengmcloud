import fastDeepEqual from "fast-deep-equal";
import { applyRealTeamInfo } from "../../../common/applyRealTeamInfo.ts";
import { realTeamLooks } from "../../../common/realTeamLooks.ts";
import type {
	LiveGamePlayByPlay,
	RealTeamInfo,
	ReplayLooks,
	Team,
	TeamSeason,
} from "../../../common/types.ts";
import { DEFAULT_TEAM_COLORS } from "../../../common/constants.ts";
import { courtOf } from "../../../common/stockCourts.ts";
import { idb } from "../../db/index.ts";
import { getMetaAttribute } from "../../db/metaAttributes.ts";
import {
	applyRealNational,
	applyRealTrophy,
	lookPictureIds,
	prunePictures,
	putRealLooks,
} from "../../util/courtPictures.ts";
import g from "../../util/g.ts";
import { toUI } from "../../util/toUI.ts";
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
// abbreviation the league had for it then: its own - or the one it was
// before a move (a Seattle season of today's Oklahoma City is Team Info's
// Seattle, not Oklahoma City named back over it). A team the league renamed
// is its own, if Team Info has it as itself by then; otherwise nothing.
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
	if (abbrev === undefined || abbrevOf(srID) === abbrev) {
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
	// saved replays still show.
	const before = new Set<string>();
	const replayUsed = new Set<string>();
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
	// Team Info has the team that season.
	const rowsByTid = new Map<number, Map<number, TeamSeason>>();
	for (const t of listed) {
		const rows = await idb.merged.teamSeasons.getAll({ tid: t.tid });
		const bySeason = new Map<number, TeamSeason>();
		for (const ts of rows) {
			bySeason.set(ts.season, ts);
			let changed;
			if (ts.season === season) {
				changed = copyNamed(t, ts);
				if (ts.pop !== t.pop) {
					ts.pop = t.pop;
					changed = true;
				}
			} else {
				const srID = srIDThen(info, t.srID, ts.abbrev, ts.season, abbrevs);
				changed = srID !== undefined && nameThen(ts, info, srID, ts.season);
			}
			if (changed) {
				await idb.cache.teamSeasons.put(ts);
			}
		}
		rowsByTid.set(t.tid, bySeason);
	}

	// Every saved replay: the teams as Team Info has them its season.
	let changedReplays = 0;
	const gids = new Set<number>([
		...((await idb.league.getAllKeys("liveGamePlayByPlay")) as number[]),
		...(await idb.cache.liveGamePlayByPlay.getAll()).map((row) => row.gid),
	]);
	for (const gid of gids) {
		const row: LiveGamePlayByPlay | undefined =
			(await idb.cache.liveGamePlayByPlay.get(gid)) ??
			(await (idb.league as any).get("liveGamePlayByPlay", gid));
		if (!row) {
			continue;
		}
		if (!row.looks) {
			// Saved before replays kept their looks (October 2026), so shown
			// with the teams as they are today. Given them as that season had
			// them, from its rows - named just above - and Team Info.
			const lookTeams: ReplayLooks["teams"] = {};
			const game = (await idb.merged.games.getAll({ gids: [gid] }))[0];
			for (const { tid } of game?.teams ?? []) {
				const t = byTid.get(tid);
				if (!t) {
					continue;
				}
				const ts = rowsByTid.get(tid)?.get(row.season);
				const srID = srIDThen(info, t.srID, ts?.abbrev, row.season, abbrevs);
				if (srID === undefined) {
					continue;
				}
				const look: ReplayLooks["teams"][number] = {};
				copyNamed(ts ?? t, look);
				nameThen(look, info, srID, row.season);
				const looks = realTeamLooks(info, srID, row.season);
				if (looks?.court || looks?.jerseySkins) {
					await putRealLooks(look, {
						...(looks.court ? { court: looks.court } : {}),
						...(looks.jerseySkins ? { jerseySkins: looks.jerseySkins } : {}),
					});
				}
				// (A team the game has a floor for gets its own; any other
				// a plain one in its colors - never today's.)
				const court = courtOf(look);
				if (court) {
					look.court = court;
				}
				lookTeams[tid] = look;
				for (const id of lookPictureIds(look)) {
					replayUsed.add(id);
				}
			}
			if (Object.keys(lookTeams).length > 0) {
				await idb.cache.liveGamePlayByPlay.put({
					...row,
					looks: { players: {}, teams: lookTeams },
				});
				changedReplays += 1;
			}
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
				if (looks?.court || looks?.jerseySkins) {
					await putRealLooks(next, {
						...(looks.court ? { court: looks.court } : {}),
						...(looks.jerseySkins ? { jerseySkins: looks.jerseySkins } : {}),
					});
				}
			}
			lookTeams[Number(key)] = next;
			for (const id of lookPictureIds(next)) {
				replayUsed.add(id);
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

	await prunePictures(before, { replaysShow: replayUsed });

	await applyRealNational(
		await getMetaAttribute("realNational"),
		(x) => setGameAttributes(x),
		{ again: true },
	);
	await applyRealTrophy(await getMetaAttribute("realTrophy"), (x) =>
		setGameAttributes(x),
	);
	await setGameAttributes({ teamInfoCache: getTeamInfoCache(teams) });
	await updateMeta();
	await toUI("realtimeUpdate", [["team", "gameAttributes"]]);
	return { teams: changedTeams, replays: changedReplays };
};
