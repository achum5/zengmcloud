import { idb } from "../db/index.ts";
import g from "./g.ts";
import type {
	AllStarLook,
	CourtDecal,
	CourtDecalPlaced,
	CourtStyle,
	CourtVersionName,
	JerseySkinIds,
	LeadInBars,
	LiveGamePlayByPlay,
	NationalBroadcast,
	ScoreBugStyle,
	StadiumLook,
	Team,
	TeamSeason,
} from "../../common/types.ts";
import { mapCourtURLs } from "../../common/courtFile.ts";
import { confDecals } from "./confMarks.ts";
import type {
	RealAllStar,
	RealLeagueLogos,
	RealLeagueNames,
	RealTeamLooks,
} from "../../common/realTeamLooks.ts";
import type { BannerSet } from "../../common/realBanners.ts";
import {
	localBroadcasts,
	mapScoreBugURLs,
	scoreBugForGame,
	scoreBugPictureIds,
	type LocalBroadcasts,
} from "../../common/scoreBug.ts";
import { STADIUM_PICTURE_KEYS } from "../../common/stadiumLook.ts";
import { nationalPictureIds } from "../../common/nationalBroadcasts.ts";
import { mapLeadInURLs } from "../../common/leadInBar.ts";
import type { CollegeNetwork } from "../../common/collegeNetworks.ts";
import {
	arenaAdPictureIds,
	withArenaAdPictures,
} from "../../common/arenaAdPictures.ts";
import {
	allVersionPictures,
	keepingVersions,
	versionOfGame,
	versionPictures,
	withVersionPictures,
} from "../../common/courtVersions.ts";

// THE PICTURES A COURT IS PAINTED WITH.
//
// A picture uploaded for one of a court's slots is kept once, by a hash of
// it, in the league's synced picture store - the one the 3D uniforms live
// in - and the court names it "pic:<id>": so it travels in the league file
// and the team record stays small. Whatever draws a court is handed it with
// its pictures filled in (see resolveCourt).
export const PIC = "pic:";
export const COURT_PICTURE_KEYS = [
	"floorImageURL",
	"logoURL",
	"trophyURL",
	"secondaryLogoURL",
	"sidelineImageURL",
	"baselineImageURL",
	"cornerLogoURL",
	"benchImageURL",
	"railImageURL",
] as const satisfies readonly (keyof CourtStyle)[];

// A picture as a data URL, at most this long (the store syncs a row as one
// document).
export const PICTURE_MAX = 700_000;
const PICTURE_TYPES = /^data:image\/(png|jpeg|webp);base64,[\w+/]+=*$/;
// A score bug's lettering, kept the same way.
export const FONT_TYPES = /^data:font\/(woff2|woff|ttf|otf);base64,[\w+/]+=*$/;

// A picture by id. The store isn't kept in memory: a picture is in the
// cache only if it was written lately, otherwise on disk.
export const pictureById = async (id: string) =>
	(await idb.cache.jerseySkins.get(id)) ??
	(await idb.league.get("jerseySkins", id));

// (Or from another league's store: an exhibition game's teams', see
// exhibitionLooks.ts.)
export type PictureReader = (
	id: string,
) => Promise<{ url: string } | undefined>;

// Keep a picture, once - its id.
export const storePicture = async (
	url: string,
	types: RegExp = PICTURE_TYPES,
): Promise<string> => {
	if (url.length > PICTURE_MAX || !types.test(url)) {
		throw new Error("Invalid picture");
	}
	const digest = await crypto.subtle.digest(
		"SHA-256",
		new TextEncoder().encode(url),
	);
	const id = Array.from(new Uint8Array(digest).slice(0, 10), (b) =>
		b.toString(16).padStart(2, "0"),
	).join("");
	if (!(await pictureById(id))) {
		await idb.cache.jerseySkins.put({ id, url, at: Date.now() });
	}
	return id;
};

// The pictures a court names - its versions' too.
export const courtPictureIds = (court: CourtStyle | undefined): string[] => {
	const ids: string[] = [];
	for (const key of COURT_PICTURE_KEYS) {
		const v = court?.[key];
		if (typeof v === "string" && v.startsWith(PIC)) {
			ids.push(v.slice(PIC.length));
		}
	}
	for (const p of allVersionPictures(court)) {
		if (p.image.startsWith(PIC)) {
			ids.push(p.image.slice(PIC.length));
		}
	}
	ids.push(...arenaAdPictureIds(court));
	return ids;
};

// Them, by id - those there are.
export const courtPictures = async (
	court: CourtStyle | undefined,
	read: PictureReader = pictureById,
): Promise<Record<string, string>> => {
	const out: Record<string, string> = {};
	for (const id of courtPictureIds(court)) {
		try {
			const row = await read(id);
			if (row) {
				out[id] = row.url;
			}
		} catch {
			// Cosmetic: that slot goes without.
		}
	}
	return out;
};

// A court with its pictures filled in, ready to draw - a picture no longer
// there leaves its slot empty.
export const resolveCourt = async (
	court: CourtStyle | undefined,
	read?: PictureReader,
): Promise<CourtStyle | undefined> => {
	if (!court || courtPictureIds(court).length === 0) {
		return court;
	}
	const pictures = await courtPictures(court, read);
	const out: CourtStyle = { ...court };
	for (const key of COURT_PICTURE_KEYS) {
		const v = out[key];
		if (typeof v === "string" && v.startsWith(PIC)) {
			const url = pictures[v.slice(PIC.length)];
			if (url === undefined) {
				delete out[key];
			} else {
				out[key] = url;
			}
		}
	}
	if (out.versions) {
		out.versions = withVersionPictures(out.versions, pictures);
	}
	if (out.arenaAds) {
		out.arenaAds = withArenaAdPictures(out.arenaAds, pictures);
	}
	return out;
};

// A network's ads for its games' boards (see NationalBroadcast.arenaAds),
// their pictures filled in.
export const resolveArenaAds = async (
	ads: NonNullable<CourtStyle["arenaAds"]>,
): Promise<NonNullable<CourtStyle["arenaAds"]>> =>
	withArenaAdPictures(ads, await courtPictures({ arenaAds: ads }));

// THE COURT'S OWN PICTURES FOR A GAME - those of the version it is played
// on (see CourtVersion), its pictures filled in - laid on as decals are.
export const versionDecals = (
	court: CourtStyle | StadiumLook | undefined,
	version: CourtVersionName | undefined,
): CourtDecalPlaced[] =>
	versionPictures(court, version)
		.filter((p) => !p.image.startsWith(PIC))
		.map((p) => ({
			href: p.image,
			...(p.adjust ? { adjust: p.adjust } : {}),
			...(p.pair ? { pair: p.pair } : {}),
		}));

// Whether a regular-season game is its home team's first at home that
// season - its home opener (see CourtVersion). Asked only of a court that
// has one.
export const isHomeOpener = async (game: {
	gid: number;
	season: number;
	day?: number;
	playoffs?: boolean;
	teams: { tid: number }[];
}): Promise<boolean> => {
	// (Before day 0: a game on no schedule - an exhibition, a scrimmage.)
	if (game.playoffs || game.day === undefined || game.day < 0) {
		return false;
	}
	const tid = game.teams[0]?.tid;
	if (tid === undefined) {
		return false;
	}
	const games = await idb.merged.games.getAll({ season: game.season });
	return !games.some(
		(x) =>
			x.gid !== game.gid &&
			!x.playoffs &&
			x.teams[0].tid === tid &&
			x.day !== undefined &&
			(x.day < game.day! || (x.day === game.day && x.gid < game.gid)),
	);
};

// A FOOTBALL STADIUM'S PICTURES (see StadiumLook), kept and filled in the
// same way as a court's.
export const stadiumPictureIds = (
	stadium: StadiumLook | undefined,
): string[] => {
	const ids: string[] = [];
	for (const key of STADIUM_PICTURE_KEYS) {
		const v = stadium?.[key];
		if (typeof v === "string" && v.startsWith(PIC)) {
			ids.push(v.slice(PIC.length));
		}
	}
	for (const p of allVersionPictures(stadium)) {
		if (p.image.startsWith(PIC)) {
			ids.push(p.image.slice(PIC.length));
		}
	}
	ids.push(...arenaAdPictureIds(stadium));
	return ids;
};

export const stadiumPictures = async (
	stadium: StadiumLook | undefined,
): Promise<Record<string, string>> => {
	const out: Record<string, string> = {};
	for (const id of stadiumPictureIds(stadium)) {
		try {
			const row = await pictureById(id);
			if (row) {
				out[id] = row.url;
			}
		} catch {
			// Cosmetic: that slot goes without.
		}
	}
	return out;
};

export const resolveStadium = async (
	stadium: StadiumLook | undefined,
): Promise<StadiumLook | undefined> => {
	if (!stadium || stadiumPictureIds(stadium).length === 0) {
		return stadium;
	}
	const pictures = await stadiumPictures(stadium);
	const out: StadiumLook = { ...stadium };
	for (const key of STADIUM_PICTURE_KEYS) {
		const v = out[key];
		if (typeof v === "string" && v.startsWith(PIC)) {
			const url = pictures[v.slice(PIC.length)];
			if (url === undefined) {
				delete out[key];
			} else {
				out[key] = url;
			}
		}
	}
	if (out.versions) {
		out.versions = withVersionPictures(out.versions, pictures);
	}
	if (out.arenaAds) {
		out.arenaAds = withArenaAdPictures(out.arenaAds, pictures);
	}
	return out;
};

// The pictures the league's decals name.
export const decalPictureIds = (decals: readonly CourtDecal[]): string[] =>
	decals
		.map((d) => d.image)
		.filter((u) => u.startsWith(PIC))
		.map((u) => u.slice(PIC.length));

// The league's decals - none in an exhibition game, which has only the
// settings it sets itself (see api/exhibitionGame.ts).
const leagueDecals = (): CourtDecal[] =>
	Object.hasOwn(g, "courtDecals") ? (g.get("courtDecals") ?? []) : [];

// THE LEAGUE'S DECALS FOR A GAME: those laid down on its occasion - every
// game, opening night (the first day of the regular season), the playoffs,
// the finals - in its season, their pictures filled in.
export const decalsForGame = async (game: {
	season: number;
	day?: number;
	playoffs?: boolean;
	finals?: boolean;
}): Promise<CourtDecalPlaced[]> => {
	const all = leagueDecals();
	const on = all.filter(
		(d) =>
			(d.from === undefined || game.season >= d.from) &&
			(d.to === undefined || game.season <= d.to) &&
			(d.when === "always" ||
				(d.when === "openingNight" && !game.playoffs && game.day === 1) ||
				(d.when === "playoffs" && game.playoffs === true) ||
				(d.when === "finals" && game.finals === true)),
	);
	const out: CourtDecalPlaced[] = [];
	for (const d of on) {
		let href: string | undefined = d.image;
		if (href.startsWith(PIC)) {
			try {
				href = (await pictureById(href.slice(PIC.length)))?.url;
			} catch {
				href = undefined;
			}
		}
		if (href) {
			out.push({
				href,
				...(d.adjust ? { adjust: d.adjust } : {}),
				...(d.pair ? { pair: d.pair } : {}),
			});
		}
	}
	return out;
};

// The league's score bug with its uploaded pictures filled in, to draw - or
// null for the default.
// A network's lead-in bars (see LeadInBars) as resolveScoreBug has a bug:
// their kept pictures and fonts as links.
export const resolveLeadInBars = async (
	bars: LeadInBars | undefined,
): Promise<LeadInBars | undefined> =>
	bars === undefined
		? undefined
		: mapLeadInURLs(bars, async (u) => {
				if (!u.startsWith(PIC)) {
					return u;
				}
				try {
					return (await pictureById(u.slice(PIC.length)))?.url;
				} catch {
					return undefined;
				}
			});

export const resolveScoreBug = async (
	bug: ScoreBugStyle | null | undefined,
	read: PictureReader = pictureById,
): Promise<ScoreBugStyle | null> => {
	if (!bug) {
		return null;
	}
	return mapScoreBugURLs(bug, async (u) => {
		if (!u.startsWith(PIC)) {
			return u;
		}
		try {
			return (await read(u.slice(PIC.length)))?.url;
		} catch {
			return undefined;
		}
	});
};

// The bug a game carries (see scoreBugForGame), its pictures not yet filled
// in. `teams`: the game's, home first.
// (`bugs`: the teams' own as a replay shows them - see replayTeamBugs.)
export const scoreBugOfGame = async (
	teams: { tid: number }[],
	bugs?: { tid: number; scoreBug?: ScoreBugStyle }[],
) =>
	scoreBugForGame(
		g.get("scoreBug"),
		bugs ?? (await teamBugs(teams)),
		g.get("userTid"),
	);

const teamBugs = async (teams: { tid: number }[]) => {
	const looked = [];
	for (const { tid } of teams) {
		looked.push({ tid, scoreBug: (await idb.cache.teams.get(tid))?.scoreBug });
	}
	return looked;
};

// A game on its teams' own broadcasts (see localBroadcasts), their pictures
// filled in - for the viewer to pick one to watch it on.
export const localBroadcastsOfGame = async (
	teams: { tid: number }[],
	shown?: { tid: number; scoreBug?: ScoreBugStyle }[],
): Promise<LocalBroadcasts | undefined> => {
	const local = localBroadcasts(
		g.get("scoreBug"),
		shown ?? (await teamBugs(teams)),
		g.get("userTid"),
	);
	if (!local) {
		return undefined;
	}
	const bugs = [];
	for (const { tid, scoreBug } of local.bugs) {
		bugs.push({ tid, scoreBug: await resolveScoreBug(scoreBug) });
	}
	return { tid: local.tid, bugs };
};

// A court - or a football stadium's field - with the game's decals laid on
// it.
export const withDecals = <T extends CourtStyle | StadiumLook>(
	look: T | undefined,
	decals: CourtDecalPlaced[],
): T | undefined => (decals.length === 0 ? look : ({ ...look, decals } as T));

// THE HOME COURT FOR A GAME (its pictures filled in): the pictures of the
// version it is played on, and the league's decals for the game, laid on it.
// (Or a football stadium's field, the same.)
export const homeCourtForGame = async <T extends CourtStyle | StadiumLook>(
	court: T | undefined,
	game: {
		gid: number;
		season: number;
		day?: number;
		playoffs?: boolean;
		finals?: boolean;
		teams: { tid: number }[];
	},
): Promise<T | undefined> => {
	const homeOpener =
		!game.playoffs &&
		(court?.versions?.homeOpener?.pictures?.length ?? 0) > 0 &&
		(await isHomeOpener(game));
	const version = versionOfGame({
		playoffs: game.playoffs,
		finals: game.finals,
		homeOpener,
	});
	const decaled = withDecals(court, [
		// (A school's conference marks first, painted on the floor under
		// anything laid on it.)
		...(await confDecals(court as CourtStyle | undefined, game)),
		...versionDecals(court, version),
		...(await decalsForGame(game)),
	]);
	// The finals: the league's trophy (from Real Team Info) where the court
	// has none of its own.
	if (game.finals && decaled && !decaled.trophyURL) {
		const trophyURL = await leagueTrophy();
		if (trophyURL !== undefined) {
			return { ...decaled, trophyURL };
		}
	}
	return decaled;
};

// THE LEAGUE'S CHAMPIONSHIP TROPHY (finalsTrophyURL), drawable: a link as it
// is, a kept picture filled in. Undefined: none.
const finalsTrophyURL = () =>
	Object.hasOwn(g, "finalsTrophyURL") ? g.get("finalsTrophyURL") : "";
const trophyPictureIds = () => {
	const url = finalsTrophyURL();
	return url.startsWith(PIC) ? [url.slice(PIC.length)] : [];
};
export const leagueTrophy = async (): Promise<string | undefined> => {
	const url = finalsTrophyURL();
	if (!url) {
		return;
	}
	if (!url.startsWith(PIC)) {
		return url;
	}
	try {
		return (await pictureById(url.slice(PIC.length)))?.url;
	} catch {
		// Cosmetic: the finals go without.
	}
};

// THE TROPHY REAL TEAM INFO CARRIES (see realTrophySchema) put on as the
// league's: written in, kept in the league like any picture. Nothing when the
// file has none, or it is the one already on. Whether anything changed.
export const applyRealTrophy = async (
	trophy: string | undefined,
	save: (attributes: { finalsTrophyURL: string }) => Promise<unknown>,
): Promise<boolean> => {
	if (trophy === undefined) {
		return false;
	}
	let url = trophy;
	if (trophy.startsWith("data:")) {
		try {
			url = `${PIC}${await storePicture(trophy)}`;
		} catch (error) {
			console.error(error);
			return false;
		}
	}
	const before = trophyPictureIds();
	if (url === finalsTrophyURL()) {
		return false;
	}
	await save({ finalsTrophyURL: url });
	await prunePictures(before);
	return true;
};

// THE ALL-STAR GAME'S LOOK (allStarLook): its two sides' uniforms and its
// floor, as Real Team Info's allStar puts them on. Null: none.
const leagueAllStarLook = (): AllStarLook | null =>
	Object.hasOwn(g, "allStarLook") ? g.get("allStarLook") : null;

// The All-Star game's side as the look dresses it (`home`: the home side,
// who wears the home uniform; the other wears the away one) and, at home,
// its floor, pictures filled in. Nothing: the look has none of that.
export const allStarSideLook = async (
	home: boolean,
): Promise<{ court?: CourtStyle; jerseySkins?: JerseySkinIds }> => {
	const look = leagueAllStarLook();
	const out: { court?: CourtStyle; jerseySkins?: JerseySkinIds } = {};
	const skin = look?.jerseySkins?.[home ? "home" : "away"];
	if (skin !== undefined) {
		out.jerseySkins = home ? { home: skin } : { away: skin };
	}
	if (home && look?.court) {
		out.court = await resolveCourt(look.court);
	}
	return out;
};

// THE ALL-STAR GAME'S LOOK REAL TEAM INFO CARRIES (see realAllStarSchema)
// put on as the league's: its pictures written in kept in the league like a
// team's (a link is its own picture), those it no longer shows let go.
// Nothing when the file has none, or it is the one already on. Whether
// anything changed.
export const applyRealAllStar = async (
	allStar: RealAllStar | undefined,
	save: (attributes: { allStarLook: AllStarLook | null }) => Promise<unknown>,
): Promise<boolean> => {
	if (allStar === undefined) {
		return false;
	}
	const before = leagueAllStarLook();
	const look: AllStarLook = {};
	await putRealLooks(look, allStar, { whole: true });
	if (JSON.stringify(look) === JSON.stringify(before ?? {})) {
		return false;
	}
	await save({
		allStarLook: look.jerseySkins || look.court ? look : null,
	});
	if (before) {
		await prunePictures(lookPictureIds(before));
	}
	return true;
};

// THE LEAGUES' LOGOS REAL TEAM INFO CARRIES (see realLeagueLogosSchema) put
// on as the league's, for the Pro/College switch and the history pages.
// Nothing when the file has none, or they're the ones already on.
export const applyRealLeagueLogos = async (
	logos: RealLeagueLogos | undefined,
	save: (attributes: {
		leagueLogo?: string;
		collegeLeagueLogo?: string;
	}) => Promise<unknown>,
): Promise<boolean> => {
	const attributes: { leagueLogo?: string; collegeLeagueLogo?: string } = {};
	if (logos?.pro !== undefined && logos.pro !== g.get("leagueLogo")) {
		attributes.leagueLogo = logos.pro;
	}
	if (
		logos?.college !== undefined &&
		logos.college !== g.get("collegeLeagueLogo")
	) {
		attributes.collegeLeagueLogo = logos.college;
	}
	if (Object.keys(attributes).length === 0) {
		return false;
	}
	await save(attributes);
	return true;
};

// THE LEAGUES' NAMES REAL TEAM INFO CARRIES (see realLeagueNamesSchema) put
// on as the league's, in place of "League" in the menus, titles and news.
// Nothing when the file has none, or they're the ones already on.
export const applyRealLeagueNames = async (
	names: RealLeagueNames | undefined,
	save: (attributes: {
		leagueName?: string;
		collegeLeagueName?: string;
	}) => Promise<unknown>,
): Promise<boolean> => {
	const attributes: { leagueName?: string; collegeLeagueName?: string } = {};
	if (names?.pro !== undefined && names.pro !== g.get("leagueName")) {
		attributes.leagueName = names.pro;
	}
	if (
		names?.college !== undefined &&
		names.college !== g.get("collegeLeagueName")
	) {
		attributes.collegeLeagueName = names.college;
	}
	if (Object.keys(attributes).length === 0) {
		return false;
	}
	await save(attributes);
	return true;
};

// Of these, the pictures a saved replay shows (see ReplayLooks) - all of
// them if the replays can't be read. Each replay is read, so only asked
// when a picture would otherwise go.
const shownInReplays = async (ids: Set<string>): Promise<Set<string>> => {
	const shown = new Set<string>();
	const check = (row: LiveGamePlayByPlay | undefined) => {
		for (const look of Object.values(row?.looks?.teams ?? {})) {
			for (const id of [
				...lookPictureIds(look),
				...stadiumPictureIds(look.stadium),
			]) {
				if (ids.has(id)) {
					shown.add(id);
				}
			}
		}
	};
	try {
		const inCache = await idb.cache.liveGamePlayByPlay.getAll();
		for (const row of inCache) {
			check(row);
		}
		const cached = new Set(inCache.map((row) => row.gid));
		for await (const cursor of idb.league
			.transaction("liveGamePlayByPlay")
			.store.iterate()) {
			if (shown.size === ids.size) {
				break;
			}
			if (!cached.has(cursor.value.gid)) {
				check(cursor.value);
			}
		}
	} catch (error) {
		console.error(error);
		return ids;
	}
	return shown;
};

// Of these, the pictures a past season's look shows (see realLooks) - all
// of them if the seasons can't be read.
const shownInSeasons = async (ids: Set<string>): Promise<Set<string>> => {
	const shown = new Set<string>();
	const check = (ts: TeamSeason | undefined) => {
		for (const id of ts ? seasonPictureIds(ts) : []) {
			if (ids.has(id)) {
				shown.add(id);
			}
		}
	};
	try {
		const inCache = await idb.cache.teamSeasons.getAll();
		for (const ts of inCache) {
			check(ts);
		}
		const cached = new Set(inCache.map((ts) => ts.rid));
		for await (const cursor of idb.league
			.transaction("teamSeasons")
			.store.iterate()) {
			if (!cached.has(cursor.value.rid)) {
				check(cursor.value);
			}
		}
	} catch (error) {
		console.error(error);
		return ids;
	}
	return shown;
};

// Of these pictures, remove any nothing uses any more - no team's uniform,
// no team's court or stadium, no decal, no past season's look, no saved
// replay (`replaysShow`: what they show, when the caller has read them
// already).
export const prunePictures = async (
	ids: Iterable<string>,
	{ replaysShow }: { replaysShow?: Iterable<string> } = {},
) => {
	// (The schools' rows too: getAll is the pro teams only.)
	const teams = [
		...(await idb.cache.teams.getAll()),
		...(await idb.cache.schools.getAll()),
	];
	const used = new Set<string>([
		...(replaysShow ?? []),
		...decalPictureIds(leagueDecals()),
		...scoreBugPictureIds(g.get("scoreBug")),
		...(g.get("nationalBroadcasts") ?? []).flatMap(nationalPictureIds),
		...(g.get("collegeNetworks") ?? []).flatMap(nationalPictureIds),
		...trophyPictureIds(),
		...lookPictureIds(leagueAllStarLook() ?? {}),
	]);
	for (const t of teams) {
		for (const id of [t.jerseySkins?.home, t.jerseySkins?.away]) {
			if (id !== undefined) {
				used.add(id);
			}
		}
		for (const id of [
			...courtPictureIds(t.court),
			...stadiumPictureIds(t.stadium),
			...scoreBugPictureIds(t.scoreBug),
		]) {
			used.add(id);
		}
	}
	// (A link to a picture hosted elsewhere is nothing of ours to remove.)
	const unused = new Set(
		[...ids].filter((id) => !used.has(id) && !/^https?:\/\//.test(id)),
	);
	if (unused.size === 0) {
		return;
	}
	const shown = new Set([
		...(await shownInSeasons(unused)),
		...(replaysShow ? [] : await shownInReplays(unused)),
	]);
	for (const id of unused) {
		if (!shown.has(id)) {
			await idb.cache.jerseySkins.delete(id);
		}
	}
};

// (A jersey picture kept is a PNG, see setJerseySkin.)
const JERSEY_PNG = /^data:image\/png;base64,[\w+/]+=*$/;

// A TEAM'S REAL LOOK PUT ON (see common/realTeamLooks.ts): each part Real
// Team Info lists for it - its jerseys, its court, its score bug - in place
// of its own, the pictures written into it kept in the league (a link is
// its own picture), and those it no longer wears let go. A part whose
// pictures can't be kept is left as it was. Whether anything changed; the
// team is saved if so.
export const applyRealTeamLooks = async (
	t: Team,
	looks: RealTeamLooks | undefined,
	{
		whole = false,
		letGo,
	}: {
		// (Its whole look: a part not listed comes off - a team moved to a new
		// city doesn't keep the old one's floor till its own is listed.)
		whole?: boolean;
		// The pictures it no longer wears added here, for the caller to let
		// go once after many teams (see prunePictures), not each time.
		letGo?: Set<string>;
	} = {},
): Promise<boolean> => {
	if (!looks) {
		return false;
	}
	const before = lookPictureIds(t);
	const changed = await putRealLooks(t, looks, { whole });
	if (changed) {
		await idb.cache.teams.put(t);
		if (letGo) {
			for (const id of before) {
				letGo.add(id);
			}
		} else {
			await prunePictures(before);
		}
	}
	return changed;
};

// The pictures of ours a look shows: its jerseys, court and score bug.
export const lookPictureIds = (look: {
	jerseySkins?: JerseySkinIds;
	court?: CourtStyle;
	scoreBug?: ScoreBugStyle | null;
}) =>
	[
		look.jerseySkins?.home,
		look.jerseySkins?.away,
		...courtPictureIds(look.court),
		...scoreBugPictureIds(look.scoreBug),
	].filter((id): id is string => id !== undefined);

// The pictures of ours a season row's looks show: the season's own, and those
// from before the league (see looksBefore.ts).
export const seasonPictureIds = (
	ts: Pick<TeamSeason, "realLooks" | "looksBefore">,
) =>
	[ts.realLooks ?? {}, ...(ts.looksBefore ?? [])].flatMap((look) =>
		lookPictureIds(look),
	);

// The parts of a real look put on whatever wears it (a team, or a team as a
// saved replay shows it), its pictures kept - not saved, nothing let go.
// Whether anything changed.
export const putRealLooks = async (
	t: {
		jerseySkins?: JerseySkinIds;
		court?: CourtStyle;
		scoreBug?: ScoreBugStyle | null;
		banners?: BannerSet;
	},
	looks: RealTeamLooks,
	{ whole = false }: { whole?: boolean } = {},
): Promise<boolean> => {
	const keep = async (url: string, types?: RegExp) =>
		url.startsWith("data:") ? `${PIC}${await storePicture(url, types)}` : url;
	let changed = false;

	if (looks.jerseySkins) {
		try {
			const skins: JerseySkinIds = {};
			for (const side of ["home", "away"] as const) {
				const url = looks.jerseySkins[side];
				if (url !== undefined) {
					skins[side] = url.startsWith("data:")
						? await storePicture(url, JERSEY_PNG)
						: url;
				}
			}
			if (skins.home === undefined && skins.away === undefined) {
				delete t.jerseySkins;
			} else {
				t.jerseySkins = skins;
			}
			changed = true;
		} catch (error) {
			console.error(error);
		}
	}

	if (looks.court) {
		try {
			const court = await mapCourtURLs(looks.court, (url) => keep(url));
			// (Its occasions' pictures - the playoffs' logos - stay on the new
			// floor, unless the whole look is put on.)
			t.court = whole ? court : keepingVersions(court, t.court);
			changed = true;
		} catch (error) {
			console.error(error);
		}
	}

	if (looks.scoreBug) {
		try {
			t.scoreBug = await mapScoreBugURLs(looks.scoreBug, (url) =>
				keep(url, url.startsWith("data:font/") ? FONT_TYPES : undefined),
			);
			changed = true;
		} catch (error) {
			console.error(error);
		}
	}

	if (looks.banners) {
		t.banners = looks.banners;
		changed = true;
	}

	if (whole) {
		for (const key of [
			"jerseySkins",
			"court",
			"scoreBug",
			"banners",
		] as const) {
			if (looks[key] === undefined && t[key] !== undefined) {
				delete t[key];
				changed = true;
			}
		}
	}

	return changed;
};

// THE NATIONAL NETWORKS REAL TEAM INFO LISTS (see realNationalSchema) put on
// in place of the league's, as applyRealTeamLooks does a team's look: the
// pictures and fonts written into them kept in the league (a link is its own
// picture), and those no longer used let go. Not when they are the very list
// it last put on (realNationalPutOn), so networks the league imported itself
// since stay until the file's list changes. A network whose pictures can't
// be kept is left out. Whether anything changed. (`again`: put on even if
// it is the list last put on - Real Team Info put on a league by hand, see
// realTeamInfoNow.ts.)
export const applyRealNational = async (
	national: NationalBroadcast[] | undefined,
	save: (attributes: {
		nationalBroadcasts: NationalBroadcast[];
		realNationalPutOn: string;
	}) => Promise<unknown>,
	{ again = false }: { again?: boolean } = {},
): Promise<boolean> => {
	if (!national) {
		return false;
	}
	const putOn = await fingerprintOf(national);
	if (!again && putOn === g.get("realNationalPutOn")) {
		return false;
	}
	const networks = await keepNetworkPictures(national);
	const before = (g.get("nationalBroadcasts") ?? []).flatMap(
		nationalPictureIds,
	);
	await save({ nationalBroadcasts: networks, realNationalPutOn: putOn });
	await prunePictures(before);
	return true;
};

// A short fingerprint of a list, to tell whether it is the one last put on.
const fingerprintOf = async (list: unknown) => {
	const digest = await crypto.subtle.digest(
		"SHA-256",
		new TextEncoder().encode(JSON.stringify(list)),
	);
	return Array.from(new Uint8Array(digest).slice(0, 10), (b) =>
		b.toString(16).padStart(2, "0"),
	).join("");
};

// Networks with the pictures and fonts written into them kept in the league
// (a link is its own picture); one whose pictures can't be kept left out.
const keepNetworkPictures = async <T extends NationalBroadcast>(
	list: T[],
): Promise<T[]> => {
	const keep = async (url: string, types?: RegExp) =>
		url.startsWith("data:") ? `${PIC}${await storePicture(url, types)}` : url;
	const networks: T[] = [];
	for (const n of list) {
		try {
			const scoreBug = await mapScoreBugURLs(n.scoreBug, (url) =>
				keep(url, url.startsWith("data:font/") ? FONT_TYPES : undefined),
			);
			const logo = n.logo === undefined ? undefined : await keep(n.logo);
			const logoDark =
				n.logoDark === undefined ? undefined : await keep(n.logoDark);
			const leadIn =
				n.leadIn === undefined
					? undefined
					: await mapLeadInURLs(n.leadIn, (url) =>
							keep(url, url.startsWith("data:font/") ? FONT_TYPES : undefined),
						);
			const arenaAds =
				n.arenaAds &&
				(await Promise.all(
					n.arenaAds.map(async (ad) =>
						ad.imageURL ? { ...ad, imageURL: await keep(ad.imageURL) } : ad,
					),
				));
			networks.push({
				...n,
				...(arenaAds ? { arenaAds } : {}),
				...(logo !== undefined ? { logo } : {}),
				...(logoDark !== undefined ? { logoDark } : {}),
				scoreBug,
				...(leadIn !== undefined ? { leadIn } : {}),
			});
		} catch (error) {
			console.error(error);
		}
	}
	return networks;
};

// THE COLLEGE NETWORKS A SCHOOL INFO FILE LISTS (see
// common/collegeNetworks.ts) put on in place of the league's, as
// applyRealNational does the pro ones. An empty list takes them off. Not
// when they are the very list last put on, unless `again`. Whether anything
// changed.
export const applyCollegeNetworks = async (
	list: CollegeNetwork[],
	save: (attributes: {
		collegeNetworks: CollegeNetwork[];
		collegeNetworksPutOn: string;
	}) => Promise<unknown>,
	{ again = false }: { again?: boolean } = {},
): Promise<boolean> => {
	const putOn = await fingerprintOf(list);
	if (!again && putOn === g.get("collegeNetworksPutOn")) {
		return false;
	}
	const networks = await keepNetworkPictures(list);
	const before = (g.get("collegeNetworks") ?? []).flatMap(nationalPictureIds);
	await save({ collegeNetworks: networks, collegeNetworksPutOn: putOn });
	await prunePictures(before);
	return true;
};
