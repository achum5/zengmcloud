import type { Player } from "../../common/types.ts";
import type {
	CardStatRow,
	CardSubject,
	CardTierShown,
} from "../../common/cardTemplate.ts";
import { tierForRank, tierShown } from "../../common/cardTiers.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { getActiveSeasonSelector } from "../db/merged/players.ts";
import { player } from "../core/index.ts";
import { getTeamInfoBySeason } from "./getTeamInfoBySeason.ts";
import { formatPlayerAwardName } from "../../common/awards.ts";
import g from "./g.ts";

// EVERY PLAYER'S CARD FOR EVERY SEASON HE PLAYED. Nothing is stored: a card
// is worked out from the season itself whenever it is shown, so it costs no
// room and stays right if a name or a face changes.
//
// A season's cards are ranked by the value each player added that season
// (win shares) - the rank picks the version (cardTiers.ts) - and numbered
// in set order: by team, then by name.

type SeasonEntry = { rank: number; card: number };
type SeasonIndex = { total: number; byPid: Map<number, SeasonEntry> };

// Finished seasons never change, so their index is kept; the season being
// played is worked out fresh each time.
const finished = new Map<string, SeasonIndex>();

const regularRows = (p: Player, season: number) =>
	p.stats.filter((row) => row.season === season && !row.playoffs);

const seasonOpen = (season: number) =>
	season === g.get("season") && g.get("phase") <= PHASE.PLAYOFFS;

export const seasonCardIndex = async (season: number): Promise<SeasonIndex> => {
	const key = `${g.get("lid")}:${season}`;
	const open = seasonOpen(season);
	if (!open) {
		const cached = finished.get(key);
		if (cached) {
			return cached;
		}
	}

	const players = await idb.merged.players.getAll(
		getActiveSeasonSelector(season),
	);
	const entries: {
		pid: number;
		tid: number;
		name: string;
		ws: number;
		min: number;
	}[] = [];
	for (const p of players) {
		const rows = regularRows(p, season);
		if (rows.length === 0) {
			continue;
		}
		let ws = 0;
		let min = 0;
		for (const row of rows) {
			ws += (row.ows ?? 0) + (row.dws ?? 0);
			min += row.min ?? 0;
		}
		entries.push({
			pid: p.pid,
			tid: rows.at(-1)!.tid,
			name: `${p.lastName} ${p.firstName}`,
			ws,
			min,
		});
	}

	// Only players who got on the floor are ranked; the rest (early in a
	// season, or never off the bench) get the base card.
	const byPid = new Map<number, SeasonEntry>();
	const ranked = entries
		.filter((e) => e.min > 0)
		.sort((a, b) => b.ws - a.ws || b.min - a.min || a.pid - b.pid);
	const numbered = [...entries].sort(
		(a, b) => a.tid - b.tid || a.name.localeCompare(b.name) || a.pid - b.pid,
	);
	const cardNumber = new Map(numbered.map((e, i) => [e.pid, i + 1]));
	for (const e of entries) {
		byPid.set(e.pid, { rank: Infinity, card: cardNumber.get(e.pid)! });
	}
	for (const [i, e] of ranked.entries()) {
		byPid.get(e.pid)!.rank = i + 1;
	}

	const index = { total: ranked.length, byPid };
	if (!open) {
		finished.set(key, index);
	}
	return index;
};

// The order a season's awards are told in on a card, best first; anything
// else comes after, as the game names it.
const AWARD_ORDER = [
	"Most Valuable Player",
	"Finals MVP",
	"Semifinals MVP",
	"Defensive Player of the Year",
	"Rookie of the Year",
	"Sixth Man of the Year",
	"Most Improved Player",
	"1st Team All-League",
	"2nd Team All-League",
	"3rd Team All-League",
	"1st Team All-Defensive",
	"2nd Team All-Defensive",
	"3rd Team All-Defensive",
	"1st Team All-Rookie",
	"2nd Team All-Rookie",
	"All-Rookie Team",
	"All-Star MVP",
	"All-Star",
	"Won Championship",
	"League Scoring Leader",
	"League Rebounding Leader",
	"League Assists Leader",
	"League Steals Leader",
	"League Blocks Leader",
	"Slam Dunk Contest Winner",
	"Three-Point Contest Winner",
];

const awardRank = (type: string) => {
	const i = AWARD_ORDER.indexOf(type);
	return i < 0 ? AWARD_ORDER.length : i;
};

const awardName = (type: string) =>
	type === "Won Championship"
		? "Champion"
		: type === "Inducted into the Hall of Fame"
			? "Hall of Fame"
			: type;

const COUNTED = [
	["Most Valuable Player", "MVP"],
	["All-Star", "All-Star"],
	["Won Championship", "Champion"],
	["1st Team All-League", "1st Team All-League"],
] as const;

// Highlight lines, from his record up to the card's season: what he won that
// season, then how many of the big ones he has by then.
export const cardFacts = (
	awards: { season: number; type: string }[],
	season: number,
	draft?: { year: number; round: number; pick: number },
	rookie?: boolean,
): string[] => {
	const facts: string[] = [];
	const thisSeason = awards
		.filter((a) => a.season === season)
		.map((a) => a.type)
		.sort((a, b) => awardRank(a) - awardRank(b));
	for (const type of thisSeason) {
		facts.push(`${season} ${awardName(type)}`);
	}
	for (const [type, label] of COUNTED) {
		const n = awards.filter(
			(a) => a.season <= season && a.type === type,
		).length;
		if (n >= 2) {
			facts.push(`${n}x ${label}`);
		}
	}
	if (rookie && draft && draft.round > 0) {
		facts.push(
			draft.round === 1
				? `No. ${draft.pick} pick in the ${draft.year} draft`
				: `Round ${draft.round}, pick ${draft.pick} in the ${draft.year} draft`,
		);
	}
	return facts;
};

const perGame = (
	totals: Record<string, number>,
	season: number,
	team: string,
): CardStatRow => {
	const gp = totals.gp ?? 0;
	const div = (n: number) => (gp > 0 ? n / gp : 0);
	const pct = (m: number, a: number) => (a > 0 ? (100 * m) / a : 0);
	return {
		season,
		team,
		gp,
		min: div(totals.min ?? 0),
		pts: div(totals.pts ?? 0),
		trb: div(totals.trb ?? 0),
		ast: div(totals.ast ?? 0),
		stl: div(totals.stl ?? 0),
		blk: div(totals.blk ?? 0),
		fgp: pct(totals.fg ?? 0, totals.fga ?? 0),
		tpp: pct(totals.tp ?? 0, totals.tpa ?? 0),
		ftp: pct(totals.ft ?? 0, totals.fta ?? 0),
	};
};

const TOTALS = [
	"gp",
	"min",
	"pts",
	"trb",
	"ast",
	"stl",
	"blk",
	"fg",
	"fga",
	"tp",
	"tpa",
	"ft",
	"fta",
];
const RATINGS = [
	"hgt",
	"stre",
	"spd",
	"jmp",
	"endu",
	"ins",
	"dnk",
	"ft",
	"fg",
	"tp",
	"oiq",
	"diq",
	"drb",
	"pss",
	"reb",
];

export type CardNoLook = Omit<CardSubject, "look">;

const seasonsPlayed = (p: Player) =>
	[
		...new Set(
			p.stats
				.filter((row) => !row.playoffs && row.tid >= 0)
				.map((row) => row.season),
		),
	].sort((a, b) => b - a);

// An award, achievement or honor card: the season's design with a banner
// saying what it is for. Unnumbered - it marks the honor, not the season.
const insert = (label: string): CardTierShown => ({ id: "insert", label });

// A player's cards for some of his seasons, newest first: each season's card,
// then one for every award that season, his No. 1 pick (rookie season), his
// Hall of Fame (last season) and each number a team retired for him (last
// season there).
const buildCards = async (
	raw: Player,
	wanted: number[],
	indexes?: Map<number, SeasonIndex>,
): Promise<CardNoLook[]> => {
	const pid = raw.pid;
	// (Loosely typed: the rows asked for are listed right here.)
	const p: any = await player.format(raw, {
		attrs: [
			"pid",
			"firstName",
			"lastName",
			"born",
			"college",
			"draft",
			"hgt",
			"weight",
			"jerseyNumber",
			"tid",
		],
		ratings: ["season", "pos", "ovr", "pot", ...RATINGS],
		stats: ["season", "tid", "abbrev", "jerseyNumber", ...TOTALS],
		statType: "totals",
		seasonType: "regularSeason",
		mergeStats: "totOnly",
		fuzz: true,
	} as any);
	if (!p) {
		return [];
	}

	const played = seasonsPlayed(raw);
	const statRows: any[] = ((p.stats ?? []) as any[]).filter(
		(row) => row.gp > 0 || row.season === g.get("season"),
	);
	statRows.sort((a, b) => a.season - b.season);
	const firstSeason =
		raw.stats.find((row) => !row.playoffs && (row.gp ?? 0) > 0)?.season ??
		played.at(-1);
	const lastSeason = played[0];
	// (A built-in award with a rank and no teams is a finish in the voting -
	// 2nd in the MVP race - not a win.)
	const awards = (raw.awards ?? [])
		.filter(
			(award: any) =>
				award.type !== undefined ||
				award.numTeams !== undefined ||
				!(award.rank > 1),
		)
		.map((award) => ({
			season: award.season,
			type: formatPlayerAwardName(award as any),
		}));
	// Left off the card under No Visible Ratings (but for the user's own
	// player) and whenever the league shows only the tens digit - a card shows
	// him as of a season he played, so no retired-player exception either.
	const ratingsHidden =
		(g.get("challengeNoRatings") && raw.tid !== g.get("userTid")) ||
		g.get("hideRatingsOnesDigit");
	const draft = raw.draft
		? {
				year: raw.draft.year,
				round: raw.draft.round ?? 0,
				pick: raw.draft.pick ?? 0,
			}
		: undefined;

	// Numbers retired for him, by the last season he played for that team.
	const retired = new Map<number, string[]>();
	if (raw.tid === PLAYER.RETIRED) {
		for (const t of await idb.cache.teams.getAll()) {
			for (const jersey of t.retiredJerseyNumbers ?? []) {
				if (jersey.pid !== pid) {
					continue;
				}
				const season = raw.stats.findLast(
					(row) => !row.playoffs && row.tid === t.tid,
				)?.season;
				if (season !== undefined) {
					retired.set(season, [
						...(retired.get(season) ?? []),
						`No. ${jersey.number} Retired`,
					]);
				}
			}
		}
	}

	const cards: CardNoLook[] = [];
	for (const season of wanted) {
		const index = indexes?.get(season) ?? (await seasonCardIndex(season));
		const entry = index.byPid.get(pid);
		const seasonRow = statRows.findLast((row) => row.season === season);
		const tid: number =
			seasonRow?.tid ?? regularRows(raw, season).at(-1)?.tid ?? raw.tid;
		const team = await getTeamInfoBySeason(tid, season);
		const through = statRows.filter((row) => row.season <= season);
		const rows = through.map((row) =>
			perGame(row, row.season, row.abbrev ?? ""),
		);
		const careerTotals: Record<string, number> = {};
		for (const row of through) {
			for (const key of TOTALS) {
				careerTotals[key] = (careerTotals[key] ?? 0) + (row[key] ?? 0);
			}
		}
		const ratingsRow =
			(p.ratings as any[]).findLast((row) => row.season <= season) ??
			p.ratings[0];
		// His first card is his rookie card if it is from his first year or
		// two as a pro (not a veteran's first season in a new league).
		const rookie =
			season === firstSeason &&
			(draft === undefined || season - draft.year <= 2);
		const card: CardNoLook = {
			pid,
			season,
			first: p.firstName,
			last: p.lastName,
			pos: ratingsRow?.pos ?? "",
			jerseyNumber: seasonRow?.jerseyNumber ?? p.jerseyNumber,
			hgt: p.hgt ?? 0,
			weight: p.weight ?? 0,
			born: p.born
				? { year: p.born.year, loc: p.born.loc || undefined }
				: undefined,
			college: p.college && p.college !== "None" ? p.college : undefined,
			draft,
			team: {
				region: team?.region ?? "",
				name: team?.name ?? "",
				abbrev: team?.abbrev ?? "",
				colors: team?.colors ?? ["#000000", "#cccccc", "#ffffff"],
			},
			ovr: ratingsRow?.ovr ?? 0,
			pot: ratingsRow?.pot ?? 0,
			ratings: Object.fromEntries(
				RATINGS.map((key) => [key, ratingsRow?.[key] ?? 0]),
			),
			ratingsHidden,
			rows,
			career: rows.length > 1 ? perGame(careerTotals, season, "") : undefined,
			facts: cardFacts(awards, season, draft, rookie),
			rookie,
			card: entry?.card,
			tier: entry
				? tierShown(tierForRank(entry.rank, index.total), pid, season)
				: undefined,
		};
		cards.push(card);

		const honors = awards
			.filter((a) => a.season === season)
			.map((a) => a.type)
			.sort((a, b) => awardRank(a) - awardRank(b))
			.map(awardName);
		if (rookie && draft?.round === 1 && draft.pick === 1) {
			honors.push("No. 1 Pick");
		}
		if (season === lastSeason && raw.hof) {
			honors.push("Hall of Fame");
		}
		honors.push(...(retired.get(season) ?? []));
		for (const honor of new Set(honors)) {
			cards.push({
				...card,
				card: undefined,
				special: `${season} ${honor}`,
				tier: insert(honor),
			});
		}
	}
	return cards;
};

// Every card a player has, newest season first. Everything but how he looks
// (the page asks for his face by season the usual way).
export const getPlayerCards = async (pid: number): Promise<CardNoLook[]> => {
	const raw = await idb.merged.players.get(pid);
	if (!raw) {
		return [];
	}
	return buildCards(raw, seasonsPlayed(raw));
};

// Rarest first: the 1/1 down to the base cards, then the award and honor
// cards; set order within each.
const VERSION_ORDER = [
	"black",
	"gold",
	"orange",
	"green",
	"blue",
	"silver",
	"base",
	"insert",
];

// A season's whole set: every player's card for it, and its award cards.
export const getSeasonCards = async (
	season: number,
	tid?: number,
): Promise<CardNoLook[]> => {
	const players = await idb.merged.players.getAll(
		getActiveSeasonSelector(season),
	);
	// Worked out once for the whole set (a season still being played is
	// otherwise ranked afresh for every card).
	const indexes = new Map([[season, await seasonCardIndex(season)]]);
	const cards: CardNoLook[] = [];
	for (const p of players) {
		const rows = regularRows(p, season);
		if (rows.length === 0 || rows.at(-1)!.tid < 0) {
			continue;
		}
		if (tid !== undefined && rows.at(-1)!.tid !== tid) {
			continue;
		}
		cards.push(...(await buildCards(p, [season], indexes)));
	}
	const order = (card: CardNoLook) =>
		VERSION_ORDER.indexOf(card.tier?.id ?? "base");
	return cards.sort(
		(a, b) =>
			order(a) - order(b) ||
			(a.card ?? 0) - (b.card ?? 0) ||
			a.last.localeCompare(b.last),
	);
};
