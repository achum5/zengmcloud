import fastDeepEqual from "fast-deep-equal";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import { COURT_PICTURE_KEYS, lookPictureIds } from "./courtPictures.ts";
import { takeArenaLooks, venueName } from "../core/game/replayLooks.ts";
import {
	allVersionPictures,
	keepingVersions,
} from "../../common/courtVersions.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { leagueGearFor } from "./realGear.ts";
import { leagueShoeFor } from "./realShoes.ts";
import { stockCourt } from "../../common/stockCourts.ts";
import type { BannerSet } from "../../common/realBanners.ts";
import type {
	CourtStyle,
	JerseySkinIds,
	ReplayLooks,
	ScoreBugStyle,
	TeamSeason,
	VenueName,
} from "../../common/types.ts";

// AN OLD REPLAY IN ITS SEASON'S REAL LOOK. A replay keeps how its teams
// looked the night it was saved (see ReplayLooks) - in a league that had no
// Team Info yet, stock floors and uniforms. Shown, its teams wear the look
// Team Info has them in that season instead (Alex 2026-12-07: Team Info
// wins), as Apply Team Info put it on the season's rows (realLooks with
// `teamInfo`) - and this season, or a college game (School Info lists no
// seasons), the team's own look today where it is the file's (its pictures
// links). A picture someone uploaded for that night (a jersey, a court, a
// score bug) is theirs and stays. Each man wears his real shoes and gear of
// that season. Nothing is written: every device works it out alike from the
// league's rows.

// The real look of a team in a season: each part what is shown (null:
// none), or undefined - nothing to say, what the replay kept.
export type RealLookThen = {
	court?: CourtStyle | null;
	jerseySkins?: JerseySkinIds;
	scoreBug?: ScoreBugStyle | null;
	banners?: BannerSet | null;
	// What its building was called.
	venue?: VenueName;
};

const isLink = (url: unknown): url is string =>
	typeof url === "string" && /^https?:\/\//i.test(url);
const isUploaded = (url: unknown): url is string =>
	typeof url === "string" &&
	(url.startsWith("pic:") || url.startsWith("data:"));
const idOf = (url: string) => (url.startsWith("pic:") ? url.slice(4) : url);

const courtURLs = (court: CourtStyle | undefined): string[] =>
	court
		? [
				...COURT_PICTURE_KEYS.map((key) => court[key]),
				...allVersionPictures(court).map((p) => p.image),
			].filter((url): url is string => typeof url === "string")
		: [];
const bugURLs = (bug: ScoreBugStyle | null | undefined): string[] =>
	bug
		? [
				bug.image,
				...bug.pieces.map((p) => p.image),
				...(bug.fonts ?? []).map((f) => f.src),
			].filter((url): url is string => typeof url === "string")
		: [];
const skinURLs = (skins: JerseySkinIds | undefined): string[] =>
	[skins?.home, skins?.away].filter(
		(url): url is string => typeof url === "string",
	);

// A file's look: its pictures are links (a Team Info or School Info file
// names its pictures by link - a court by its floor picture).
export const linkedCourt = (court: CourtStyle | undefined) =>
	isLink(court?.floorImageURL);
export const linkedSkins = (skins: JerseySkinIds | undefined) => {
	const urls = skinURLs(skins);
	return urls.length > 0 && urls.every(isLink);
};
export const linkedBug = (bug: ScoreBugStyle | null | undefined) => {
	const urls = bugURLs(bug);
	return urls.length > 0 && urls.every(isLink);
};

// UPLOADED BY SOMEONE: a part with a picture of the league's own (kept in
// it, or written in) that no Team Info look of the team's seasons has -
// `real`, the pictures those name (see lookPictureIds).
export const uploadedCourt = (
	court: CourtStyle | undefined,
	real: ReadonlySet<string>,
) => courtURLs(court).some((url) => isUploaded(url) && !real.has(idOf(url)));
export const uploadedSkins = (
	skins: JerseySkinIds | undefined,
	real: ReadonlySet<string>,
) => skinURLs(skins).some((url) => !isLink(url) && !real.has(url));
export const uploadedBug = (
	bug: ScoreBugStyle | null | undefined,
	real: ReadonlySet<string>,
) => bugURLs(bug).some((url) => isUploaded(url) && !real.has(idOf(url)));

// The pictures of the Team Info looks a team's season rows keep.
export const realPictureIds = (
	rows: readonly Pick<TeamSeason, "realLooks">[],
): Set<string> =>
	new Set(
		rows.flatMap((ts) => (ts.realLooks ? lookPictureIds(ts.realLooks) : [])),
	);

const rowsOf = (tid: number) => idb.merged.teamSeasons.getAll({ tid });

// What a team wore in `season` as its real look (see RealLookThen).
export const realLookThen = async (
	tid: number,
	season: number,
	rows?: TeamSeason[],
): Promise<RealLookThen | undefined> => {
	if (tid < 0) {
		return undefined;
	}
	const school = isSchoolTid(tid);
	if (!school && season < g.get("season")) {
		rows ??= await rowsOf(tid);
		const row = rows.find((ts) => ts.season === season);
		const real = row?.realLooks;
		if (!row || !real?.teamInfo) {
			return undefined;
		}
		return {
			// (No floor listed: the stock floor of the team as named then.)
			court: real.court ?? stockCourt(row) ?? null,
			// (No uniforms listed: as kept - see realLooks.)
			...(real.jerseySkins ? { jerseySkins: real.jerseySkins } : {}),
			scoreBug: real.scoreBug ?? null,
			banners: real.banners ?? null,
			...(real.venue ? { venue: real.venue } : {}),
		};
	}
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		return undefined;
	}
	const venue = (school ? await idb.cache.schools.get(sidOfTid(tid)) : t)
		?.venue;
	return {
		...(linkedCourt(t.court) ? { court: t.court } : {}),
		...(linkedSkins(t.jerseySkins) ? { jerseySkins: t.jerseySkins } : {}),
		...(!school && linkedBug(t.scoreBug) ? { scoreBug: t.scoreBug } : {}),
		...(!school && t.banners ? { banners: t.banners } : {}),
		...(venue ? { venue: venueName(venue) } : {}),
	};
};

// A saved replay's looks (see ReplayLooks) in its season's real look.
export const withRealLooks = async (
	looks: ReplayLooks,
	game: { season: number; teams: readonly { tid: number }[] },
): Promise<ReplayLooks> => {
	const { season } = game;
	const teams: ReplayLooks["teams"] = { ...looks.teams };
	const banners = new Map<number, BannerSet | null | undefined>();
	const venues = new Map<number, VenueName>();
	for (const [key, kept] of Object.entries(looks.teams)) {
		const tid = Number(key);
		if (!(tid >= 0)) {
			continue;
		}
		const rows = await rowsOf(tid);
		const real = await realLookThen(tid, season, rows);
		if (!real) {
			continue;
		}
		banners.set(tid, real.banners);
		if (real.venue) {
			venues.set(tid, real.venue);
		}
		const ids = realPictureIds(rows);
		const next = { ...kept };
		if (real.court !== undefined && !uploadedCourt(kept.court, ids)) {
			if (real.court === null) {
				delete next.court;
			} else {
				// (Its occasions' pictures, as kept, on the real floor.)
				next.court = keepingVersions(real.court, kept.court);
			}
		}
		if (real.jerseySkins && !uploadedSkins(kept.jerseySkins, ids)) {
			next.jerseySkins = real.jerseySkins;
		}
		if (real.scoreBug !== undefined && !uploadedBug(kept.scoreBug, ids)) {
			next.scoreBug = real.scoreBug;
		}
		teams[tid] = next;
	}

	// Each man's real shoes and gear that season.
	const players: ReplayLooks["players"] = { ...looks.players };
	for (const [key, kept] of Object.entries(looks.players)) {
		const p = await idb.merged.players.get(Number(key));
		if (!p) {
			continue;
		}
		// (Nothing listed for him: as the replay kept him.)
		const next = { ...kept };
		const tid = p.stats.findLast((row) => row.season === season)?.tid ?? p.tid;
		const shoe = leagueShoeFor(p, season, tid);
		if (shoe !== undefined) {
			next.realShoe = shoe;
		} else if (p.realShoes) {
			delete next.realShoe;
		}
		const gear = leagueGearFor(p, season, tid);
		if (gear !== undefined) {
			next.realGear = gear;
		} else if (p.realGear) {
			delete next.realGear;
		}
		players[Number(key)] = next;
	}

	// The home building as it was called that season, its banners in the
	// style it had.
	let arena = looks.arena;
	const homeTid = game.teams[0]?.tid;
	const venue = homeTid === undefined ? undefined : venues.get(homeTid);
	if (arena && !arena.site && venue !== undefined) {
		arena = { ...arena, named: venue };
	}
	const style = homeTid === undefined ? undefined : banners.get(homeTid);
	if (
		arena &&
		!arena.site &&
		homeTid !== undefined &&
		style !== undefined &&
		!fastDeepEqual(style ?? undefined, arena.bannerStyle)
	) {
		const fresh = await takeArenaLooks(homeTid, season, undefined, {
			bannerStyle: style,
		});
		if (fresh) {
			const { bannerStyle: _, honors: __, ...rest } = arena;
			arena = {
				...rest,
				retired: fresh.retired,
				...(fresh.bannerStyle ? { bannerStyle: fresh.bannerStyle } : {}),
				...(fresh.honors ? { honors: fresh.honors } : {}),
			};
		}
	}

	return { ...looks, teams, players, ...(arena ? { arena } : {}) };
};

// The teams' own score bugs on a replay (for scoreBugForGame): as it kept
// them (see withRealLooks), or - a replay that kept none - its season's from
// Apply Team Info, or today's.
export const replayTeamBugs = async (
	game: { season: number; teams: readonly { tid: number }[] },
	looks: ReplayLooks | undefined,
): Promise<{ tid: number; scoreBug?: ScoreBugStyle }[]> => {
	const out = [];
	for (const { tid } of game.teams) {
		const kept = looks?.teams[tid]?.scoreBug;
		let bug: ScoreBugStyle | null | undefined = kept;
		if (bug === undefined && tid >= 0) {
			bug = (await realLookThen(tid, game.season))?.scoreBug;
			if (bug === undefined) {
				bug = (await idb.cache.teams.get(tid))?.scoreBug;
			}
		}
		out.push({ tid, ...(bug ? { scoreBug: bug } : {}) });
	}
	return out;
};

// The home team's building on a replay that kept none (see takeArenaLooks):
// its banners' style and its name its season's from Apply Team Info, or
// undefined - today's.
export const replayBuilding = async (tid: number, season: number) => {
	const real = await realLookThen(tid, season);
	return { bannerStyle: real?.banners, venue: real?.venue };
};
