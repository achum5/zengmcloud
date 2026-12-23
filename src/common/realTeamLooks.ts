import * as z from "zod";
import type {
	CourtStyle,
	JerseySkinIds,
	NationalBroadcast,
	RealTeamInfo,
	ScoreBugStyle,
} from "./types.ts";
import { checkCourt, courtURLs } from "./courtFile.ts";
import type { BannerSet } from "./realBanners.ts";
import { parseNationalBroadcasts } from "./nationalBroadcasts.ts";
import { parseScoreBug } from "./scoreBug.ts";
import { leadInURLs } from "./leadInBar.ts";

// A TEAM'S LOOK FOR A SEASON, FROM REAL TEAM INFO: its 3D uniforms (the home
// and away jersey pictures - see JerseySkin), its court and its score bug,
// its banners' style (common/realBanners.ts),
// the real ones season by season. A season's entry holds from that season
// until the next one listed, and is put on each new season in every real
// players league (see applyRealTeamLooks in worker/util/courtPictures.ts).
//
// Its pictures are links (https://...) or written in as data URLs, which
// are kept in the league when the look is put on, so the team record names
// them only by id. Not "pic:" ids: those name pictures kept in one league.

// (The league's picture store's limit, see PICTURE_MAX.)
const PICTURE_MAX = 700_000;
const LINK = /^https?:\/\/\S{1,2000}$/;
const IMAGE = /^data:image\/(?:png|jpeg|webp);base64,/;
// A jersey picture's swatches are read back exactly: lossless only.
const PNG = /^data:image\/png;base64,/;
const FONT = /^data:font\/(?:woff2|woff|ttf|otf);base64,/;

const isPicture = (url: string, written: RegExp) =>
	LINK.test(url) || (url.length <= PICTURE_MAX && written.test(url));

const PICTURE_PROBLEM =
	"should be a link (https://...) or a picture written in (a data URL)";

const jerseyPicture = z.string().refine((url) => isPicture(url, PNG), {
	message: `A jersey ${PICTURE_PROBLEM}, a PNG.`,
});

export const realJerseySkinsSchema = z.object({
	home: jerseyPicture.exactOptional(),
	away: jerseyPicture.exactOptional(),
});

export const realCourtSchema = z
	.unknown()
	.transform((value, ctx): CourtStyle => {
		const court = checkCourt(value);
		if (typeof court === "string") {
			ctx.addIssue({ code: "custom", message: `court: ${court}` });
			return z.NEVER;
		}
		for (const url of courtURLs(court)) {
			if (!isPicture(url, IMAGE)) {
				ctx.addIssue({
					code: "custom",
					message: `court: a picture ${PICTURE_PROBLEM}.`,
				});
				return z.NEVER;
			}
		}
		return court;
	});

// What is wrong with a score bug's pictures and fonts, if anything.
const bugURLProblem = (bug: ScoreBugStyle) => {
	const urls = [
		...(bug.image === undefined ? [] : [{ url: bug.image, font: false }]),
		...bug.pieces.flatMap((p) =>
			p.image === undefined ? [] : [{ url: p.image, font: false }],
		),
		...(bug.fonts ?? []).map((f) => ({ url: f.src, font: true })),
		// (Its lead-in's too - see LeadInBars.)
		...leadInURLs(bug.leadIn),
	];
	for (const { url, font } of urls) {
		if (!isPicture(url, font ? FONT : IMAGE)) {
			return `a ${font ? "font" : "picture"} ${PICTURE_PROBLEM}.`;
		}
	}
};

export const realScoreBugSchema = z
	.unknown()
	.transform((value, ctx): ScoreBugStyle => {
		const bug = parseScoreBug(value);
		if (typeof bug === "string") {
			ctx.addIssue({ code: "custom", message: `scoreBug: ${bug}` });
			return z.NEVER;
		}
		const problem = bugURLProblem(bug);
		if (problem !== undefined) {
			ctx.addIssue({ code: "custom", message: `scoreBug: ${problem}` });
			return z.NEVER;
		}
		return bug;
	});

// THE NATIONAL NETWORKS a Real Team Info file can list beside its teams, as
// "national" (as in a team looks file - see NationalBroadcast): put on in
// every real players league, each look's seasons (from/to) picking a year's
// (see applyRealNational in worker/util/courtPictures.ts).
export const realNationalSchema = z
	.unknown()
	.transform((value, ctx): NationalBroadcast[] => {
		const networks = parseNationalBroadcasts(value);
		if (typeof networks === "string") {
			ctx.addIssue({ code: "custom", message: `national: ${networks}` });
			return z.NEVER;
		}
		for (const n of networks) {
			const problem =
				bugURLProblem(n.scoreBug) ??
				([n.logo, n.logoDark].some(
					(logo) => logo !== undefined && !isPicture(logo, IMAGE),
				)
					? `a logo ${PICTURE_PROBLEM}.`
					: undefined) ??
				(n.arenaAds?.some(
					(ad) => ad.imageURL !== undefined && !isPicture(ad.imageURL, IMAGE),
				)
					? `an ad's picture ${PICTURE_PROBLEM}.`
					: undefined);
			if (problem !== undefined) {
				ctx.addIssue({
					code: "custom",
					message: `national: ${n.network}: ${problem}`,
				});
				return z.NEVER;
			}
		}
		return networks;
	});

// THE CHAMPIONSHIP TROPHY a Real Team Info file can carry beside its teams,
// as "trophy": a picture (a link, or written in as a data URL) put on at
// center court for the finals in every real players league (see
// applyRealTrophy in worker/util/courtPictures.ts). The game has none of its
// own: without one, the finals floor is the home floor as always.
export const realTrophySchema = z
	.string()
	.refine((url) => isPicture(url, IMAGE), {
		message: `trophy: the picture ${PICTURE_PROBLEM}.`,
	});

// THE ALL-STAR GAME'S LOOK a Real Team Info file can carry beside its teams,
// as "allStar": the two sides' uniforms (the home side wears "home", the
// other "away" - pictures, as a team's jerseySkins) and the floor it is
// played on (a court, as a team's). Put on in a league along with the rest
// of the file (applyRealAllStar), the same every season. The game has none
// of its own: without one, the All-Star game looks as it always has.
export const realAllStarSchema = z.object({
	jerseySkins: realJerseySkinsSchema.exactOptional(),
	court: realCourtSchema.exactOptional(),
});
export type RealAllStar = z.infer<typeof realAllStarSchema>;

// THE LEAGUES' LOGOS a Real Team Info file can carry beside its teams, as
// "leagueLogos": {"pro": link, "college": link}, each optional. Put on in
// a league along with the rest of the file (applyRealLeagueLogos), shown in
// place of the words on the Pro/College switch and beside the league's
// name on its history pages. The game has none of its own.
export const realLeagueLogosSchema = z.object({
	pro: z
		.string()
		.regex(LINK, { message: "leagueLogos: pro should be a link (https://...)" })
		.optional(),
	college: z
		.string()
		.regex(LINK, {
			message: "leagueLogos: college should be a link (https://...)",
		})
		.optional(),
});
export type RealLeagueLogos = z.infer<typeof realLeagueLogosSchema>;

// THE LEAGUES' NAMES a Real Team Info file can carry beside its teams, as
// "leagueNames": {"pro": "NBA", "college": "NCAA"}, each optional. Put on in
// a league along with the rest of the file (applyRealLeagueNames), in place
// of the word "League" in the menus, page titles and news. The game has
// none of its own.
const leagueNameField = (side: string) =>
	z
		.string()
		.trim()
		.min(1, { message: `leagueNames: ${side} should not be blank` })
		.max(20, { message: `leagueNames: ${side} should be 20 letters at most` })
		.optional();
export const realLeagueNamesSchema = z.object({
	pro: leagueNameField("pro"),
	college: leagueNameField("college"),
});
export type RealLeagueNames = z.infer<typeof realLeagueNamesSchema>;

// A Real Team Info file's teams, and its national networks, trophy, shoes
// (see common/realShoes.ts), players' gear (common/realGear.ts) and game
// balls (common/realBall.ts) apart (each undefined: none listed).
export const splitRealTeamInfo = (
	raw: unknown,
): {
	teams: unknown;
	national: unknown;
	trophy: unknown;
	// The trophy's shapes, for the 3D game (common/realTrophyShapes.ts).
	trophyShapes: unknown;
	shoes: unknown;
	gear: unknown;
	ball: unknown;
	// The college schools and conferences (realSchoolInfoSchema), in the same
	// file as the pro teams.
	college: unknown;
	// The pro and college leagues' logos (realLeagueLogosSchema).
	leagueLogos: unknown;
	// And names (realLeagueNamesSchema).
	leagueNames: unknown;
	// The All-Star game's look (realAllStarSchema).
	allStar: unknown;
} => {
	if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
		return {
			teams: raw,
			national: undefined,
			trophy: undefined,
			trophyShapes: undefined,
			shoes: undefined,
			gear: undefined,
			ball: undefined,
			college: undefined,
			leagueLogos: undefined,
			leagueNames: undefined,
			allStar: undefined,
		};
	}
	const {
		national,
		trophy,
		trophyShapes,
		shoes,
		gear,
		ball,
		college,
		leagueLogos,
		leagueNames,
		allStar,
		...teams
	} = raw as Record<string, unknown>;
	return {
		teams,
		national,
		trophy,
		trophyShapes,
		shoes,
		gear,
		ball,
		college,
		leagueLogos,
		leagueNames,
		allStar,
	};
};

export type RealTeamLooks = {
	jerseySkins?: JerseySkinIds;
	court?: CourtStyle;
	scoreBug?: ScoreBugStyle;
	// Its banners' style (see common/realBanners.ts).
	banners?: BannerSet;
};

export const REAL_LOOK_KEYS = [
	"jerseySkins",
	"court",
	"scoreBug",
	"banners",
] as const;

// A team's look for a season: with `exactSeason`, only what is listed for
// that very season; otherwise each part as last listed up to it (the team's
// own entry, under its seasons, before any of them). Undefined: nothing.
export const realTeamLooks = (
	realTeamInfo: RealTeamInfo | undefined,
	srID: string | undefined,
	season: number,
	{ exactSeason = false }: { exactSeason?: boolean } = {},
): RealTeamLooks | undefined => {
	const root = srID === undefined ? undefined : realTeamInfo?.[srID];
	if (!root) {
		return;
	}
	const listed = Object.keys(root.seasons ?? {})
		.map((x) => Number.parseInt(x))
		.filter((x) => !Number.isNaN(x) && x <= season)
		.sort((a, b) => a - b);
	const entries = exactSeason
		? listed.includes(season)
			? [root.seasons![season]!]
			: []
		: [root, ...listed.map((x) => root.seasons![x]!)];
	const out: RealTeamLooks = {};
	for (const entry of entries) {
		for (const key of REAL_LOOK_KEYS) {
			if (entry[key] !== undefined) {
				(out as any)[key] = entry[key];
			}
		}
	}
	return Object.keys(out).length > 0 ? out : undefined;
};
