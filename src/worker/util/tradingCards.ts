import type { Player } from "../../common/types.ts";
import type {
	CardStatRow,
	CardSubject,
	CardTierShown,
} from "../../common/cardTemplate.ts";
import { CARD_TIERS, tierForRank, tierShown } from "../../common/cardTiers.ts";
import {
	bigGames,
	bigSeasons,
	CARD_KINDS,
	careerMilestones,
	draftCardLabel,
	farewellCard,
	leaderCard,
	playoffCardLabel,
	teamLeaders,
	type CardKindId,
	type CareerCounts,
	type Led,
	type SeasonHighs,
	type SeasonTotals,
	type TeamLine,
} from "../../common/cardKinds.ts";
import { atLevel, proStatsRows } from "../../common/college.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { getActiveSeasonSelector } from "../db/merged/players.ts";
import { player } from "../core/index.ts";
import { getPlayoffsByConf } from "../core/season/getPlayoffsByConf.ts";
import { getTeamInfoBySeason } from "./getTeamInfoBySeason.ts";
import { formatPlayerAwardName } from "../../common/awards.ts";
import g from "./g.ts";
import helpers from "./helpers.ts";
import { collegeLine } from "./proCollege.ts";

// EVERY PLAYER'S CARD FOR EVERY SEASON HE PLAYED. Nothing is stored: a card
// is worked out from the season itself whenever it is shown, so it costs no
// room and stays right if a name or a face changes.
//
// A season's cards are ranked by the value each player added that season
// (win shares) - the rank picks the version (cardTiers.ts) - and numbered
// in set order: by team, then by name. A season can bring him more cards
// besides (cardKinds.ts): for an award, leading his team, a career
// milestone, a big game, a big season, the playoffs, his farewell, the
// draft, and the team he left in the middle of it.

type SeasonEntry = { rank: number; card: number };
type SeasonIndex = {
	total: number;
	byPid: Map<number, SeasonEntry>;
	// The teams a player led in points, rebounds or assists a game.
	leaders: Map<number, { tid: number; led: Led[] }[]>;
};

// Finished seasons never change, so their index is kept; the season being
// played is worked out fresh each time.
const finished = new Map<string, SeasonIndex>();

const regularRows = (p: Player, season: number) =>
	proStatsRows(p.stats).filter((row) => row.season === season && !row.playoffs);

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
	// What every player did for each team he played for.
	const teams = new Map<number, Map<number, TeamLine>>();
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
			if (row.tid < 0 || !((row.gp ?? 0) > 0)) {
				continue;
			}
			const team = teams.get(row.tid) ?? new Map<number, TeamLine>();
			teams.set(row.tid, team);
			const line = team.get(p.pid) ?? {
				pid: p.pid,
				gp: 0,
				pts: 0,
				trb: 0,
				ast: 0,
			};
			team.set(p.pid, line);
			line.gp += row.gp ?? 0;
			line.pts += row.pts ?? 0;
			line.trb += (row.orb ?? 0) + (row.drb ?? 0);
			line.ast += row.ast ?? 0;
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

	const leaders: SeasonIndex["leaders"] = new Map();
	for (const [tid, team] of teams) {
		for (const [pid, led] of teamLeaders([...team.values()])) {
			leaders.set(pid, [...(leaders.get(pid) ?? []), { tid, led }]);
		}
	}

	const index = { total: ranked.length, byPid, leaders };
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
			proStatsRows(p.stats)
				.filter((row) => !row.playoffs && row.tid >= 0)
				.map((row) => row.season),
		),
	].sort((a, b) => b - a);

// A card of one of the other kinds: the season's design with a banner saying
// what it is for. Unnumbered - it marks the honor, not the season.
const kindShown = (id: CardKindId, label: string): CardTierShown => ({
	id,
	label,
});

const COUNTS = ["pts", "trb", "ast", "stl", "blk", "tp", "gp"] as const;
const noCounts = (): CareerCounts => ({
	pts: 0,
	trb: 0,
	ast: 0,
	stl: 0,
	blk: 0,
	tp: 0,
	gp: 0,
});
const rowCount = (row: any, key: (typeof COUNTS)[number]): number =>
	key === "trb" ? (row.orb ?? 0) + (row.drb ?? 0) : (row[key] ?? 0);

// His most in a game over some stat rows (a season's, or a postseason's),
// and how many games of each rare kind. (A row's high is [most, the game].)
const HIGHS = ["pts", "trb", "ast", "stl", "blk", "tp"] as const;
const FEATS = ["td", "qd", "fxf"] as const;
const highsOf = (rows: any[]): SeasonHighs => {
	const highs: SeasonHighs = {};
	for (const row of rows) {
		for (const key of HIGHS) {
			const most = row[`${key}Max`]?.[0];
			if (typeof most === "number" && most > (highs[key] ?? 0)) {
				highs[key] = most;
			}
		}
		for (const key of FEATS) {
			highs[key] = (highs[key] ?? 0) + (row[key] ?? 0);
		}
	}
	return highs;
};

// The round a team's season ended in, as the game names it. Kept for
// finished seasons (asked once for every player on a playoff team).
type Finish = { round?: string; text: string };
const finishes = new Map<string, Finish | undefined>();
const playoffFinish = async (
	tid: number,
	season: number,
): Promise<Finish | undefined> => {
	const key = `${g.get("lid")}:${tid}:${season}`;
	const open = seasonOpen(season);
	if (!open && finishes.has(key)) {
		return finishes.get(key);
	}
	const teamSeason = await idb.merged.teamSeasons.getByTidSeason(tid, season);
	const won = teamSeason?.playoffRoundsWon ?? -1;
	let finish: Finish | undefined;
	if (won >= 0) {
		const numPlayoffRounds = g.get("numGamesPlayoffSeries", season).length;
		const playoffsByConf = await getPlayoffsByConf(season);
		finish = {
			round: helpers.playoffRoundName(
				Math.min(won, numPlayoffRounds - 1),
				numPlayoffRounds,
				playoffsByConf,
			),
			text: helpers.roundsWonText({
				playoffRoundsWon: won,
				numPlayoffRounds,
				playoffsByConf,
			}),
		};
	}
	if (!open) {
		finishes.set(key, finish);
	}
	return finish;
};

// A playoff card goes to a player who averaged this many minutes there.
const PLAYOFF_MINUTES = 15;

const upperFirst = (text: string) =>
	text.charAt(0).toUpperCase() + text.slice(1);

// A team leader's card, as the cards are made below: what it is called, then
// its banner and the line on its back.
const leaderParts = (led: Led[], abbrev: string) => {
	const { label, special, fact } = leaderCard(led, abbrev);
	return [label, { special, fact }] as const;
};

// A player's cards for some of his seasons, newest first: each season's card,
// then one for every award that season, his Hall of Fame (last season) and
// each number a team retired for him (last season there), then the teams he
// led, the season's milestones, big games, the season itself if it was a big
// one, playoffs, his farewell (last season), his draft (rookie season) and
// the teams he left in the middle of it.
const buildCards = async (
	rawAll: Player,
	wanted: number[],
	indexes?: Map<number, SeasonIndex>,
): Promise<CardNoLook[]> => {
	// (His pro career: the cards are the pro league's.)
	const raw = atLevel(rawAll, "pro");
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
		ratings: ["season", "pos", "ovr", "pot", "coarse", ...RATINGS],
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
	// player), and wherever the season's row is shown only to the tens digit (a
	// card has no room for a "6"): a card shows him as of that season, so it
	// goes by that season's row, exact where his page shows it exact.
	const noRatings = g.get("challengeNoRatings") && raw.tid !== g.get("userTid");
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

	// His regular-season stat rows, for the round numbers his career passed.
	const regular = raw.stats.filter((row) => !row.playoffs && row.tid >= 0);
	const factor = helpers.quarterLengthFactor();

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
			college: [collegeLine(p)].find((c) => c !== "" && c !== "None"),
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
			ratingsHidden: noRatings || !!ratingsRow?.coarse,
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

		// The season's other cards (cardKinds.ts). `label` is what it is
		// called under the card; `special` what its banner says, if not that.
		const another = (
			kind: CardKindId,
			label: string,
			more: Partial<CardNoLook> & { fact?: string } = {},
		) => {
			const { fact, ...rest } = more;
			cards.push({
				...card,
				card: undefined,
				special: label,
				tier: kindShown(kind, label),
				facts:
					fact === undefined
						? card.facts
						: [fact, ...card.facts.filter((line) => line !== fact)],
				...rest,
			});
		};

		const honors = awards
			.filter((a) => a.season === season)
			.map((a) => a.type)
			.sort((a, b) => awardRank(a) - awardRank(b))
			.map(awardName);
		if (season === lastSeason && raw.hof) {
			honors.push("Hall of Fame");
		}
		honors.push(...(retired.get(season) ?? []));
		for (const honor of new Set(honors)) {
			another("insert", honor, { special: `${season} ${honor}` });
		}

		// The teams he led in points, rebounds or assists a game - one he
		// has left since, in its uniform.
		for (const { tid: ledTid, led } of index.leaders.get(pid) ?? []) {
			if (ledTid === tid) {
				another("leader", ...leaderParts(led, card.team.abbrev));
				continue;
			}
			const old = await getTeamInfoBySeason(ledTid, season);
			if (!old) {
				continue;
			}
			const [label, more] = leaderParts(led, old.abbrev);
			another("leader", label, {
				...more,
				jerseyNumber:
					regularRows(raw, season).findLast((row) => row.tid === ledTid)
						?.jerseyNumber ?? card.jerseyNumber,
				team: {
					region: old.region,
					name: old.name,
					abbrev: old.abbrev,
					colors: old.colors,
				},
				wear: { colors: old.colors, jersey: old.jersey, tid: ledTid },
			});
		}

		// The round numbers his career passed this season.
		const before = noCounts();
		const after = noCounts();
		for (const row of regular) {
			if (row.season > season) {
				continue;
			}
			for (const key of COUNTS) {
				const n = rowCount(row, key);
				after[key] += n;
				if (row.season < season) {
					before[key] += n;
				}
			}
		}
		for (const { label, fact } of careerMilestones(before, after)) {
			another("milestone", label, { fact });
		}

		// His biggest games.
		const stints = regularRows(raw, season).filter(
			(row) => row.tid >= 0 && (row.gp ?? 0) > 0,
		);
		for (const { label, fact } of bigGames(highsOf(stints), season, {
			factor,
		})) {
			another("game", label, { fact });
		}

		// The season itself, if it was a big one.
		const inAll: SeasonTotals = {
			gp: 0,
			pts: 0,
			trb: 0,
			ast: 0,
			stl: 0,
			blk: 0,
			fg: 0,
			fga: 0,
			tp: 0,
			tpa: 0,
			ft: 0,
			fta: 0,
		};
		for (const row of stints as any[]) {
			for (const key of Object.keys(inAll) as (keyof SeasonTotals)[]) {
				inAll[key] +=
					key === "trb" ? (row.orb ?? 0) + (row.drb ?? 0) : (row[key] ?? 0);
			}
		}
		for (const { label, fact } of bigSeasons(inAll, season, {
			numGames: g.get("numGames", season),
			factor,
		})) {
			another("feat", label, { fact });
		}

		// The playoffs, named for how far his team went - if he was in its
		// rotation there (PLAYOFF_MINUTES a game), not at the end of its bench.
		const playoffRows = raw.stats.filter(
			(row) =>
				row.playoffs &&
				row.season === season &&
				row.tid >= 0 &&
				(row.gp ?? 0) > 0,
		);
		let playoffMinutes = 0;
		const total = noCounts();
		for (const row of playoffRows) {
			playoffMinutes += row.min ?? 0;
			for (const key of COUNTS) {
				total[key] += rowCount(row, key);
			}
		}
		if (total.gp > 0 && playoffMinutes / total.gp >= PLAYOFF_MINUTES * factor) {
			const finish = await playoffFinish(playoffRows.at(-1)!.tid, season);
			const banner = playoffCardLabel(season, finish?.round);
			const each = (n: number) => (n / total.gp).toFixed(1);
			const line = `Playoffs: ${each(total.pts)} pts, ${each(total.trb)} reb, ${each(total.ast)} ast`;
			another("playoffs", banner.slice(String(season).length + 1), {
				special: banner,
				facts: [
					...(finish?.text ? [`${upperFirst(finish.text)} in ${season}`] : []),
					line,
					...card.facts,
				],
			});
		}
		for (const { label, fact } of bigGames(highsOf(playoffRows), season, {
			playoffs: true,
			factor,
		})) {
			another("game", label, { fact });
		}

		// His farewell.
		if (season === lastSeason && raw.tid === PLAYER.RETIRED) {
			const farewell = farewellCard({
				lastSeason,
				draftYear: raw.draft?.year,
				retiredYear: raw.retiredYear,
				bornYear: raw.born?.year,
				diedYear: raw.diedYear,
				allStar: awards.some((award) => award.type === "All-Star"),
			});
			if (farewell) {
				another("farewell", farewell.label, { fact: farewell.fact });
			}
		}

		// His draft, in the uniform of the team that picked him.
		if (rookie && draft && draft.round > 0 && (raw.draft.tid ?? -1) >= 0) {
			const drafter = await getTeamInfoBySeason(raw.draft.tid, season);
			if (drafter) {
				another(
					"draft",
					draft.round === 1 && draft.pick === 1 ? "No. 1 Pick" : "Draft Pick",
					{
						special: draftCardLabel(draft),
						fact: cardFacts([], season, draft, true)[0],
						team: {
							region: drafter.region,
							name: drafter.name,
							abbrev: drafter.abbrev,
							colors: drafter.colors,
						},
						wear: {
							colors: drafter.colors,
							jersey: drafter.jersey,
							tid: raw.draft.tid,
						},
					},
				);
			}
		}

		// A team he left in the middle of the season, in its uniform: where
		// he was traded to, if it was a trade, or where he ended up.
		const lastStint = stints.at(-1);
		const left = new Set<number>();
		for (const [i, row] of stints.entries()) {
			if (!lastStint || row.tid === lastStint.tid || left.has(row.tid)) {
				continue;
			}
			left.add(row.tid);
			const old = await getTeamInfoBySeason(row.tid, season);
			const next = stints.slice(i + 1).find((later) => later.tid !== row.tid);
			if (!old || !next) {
				continue;
			}
			const traded = raw.transactions?.some(
				(move) =>
					move.type === "trade" &&
					move.season === season &&
					move.fromTid === row.tid &&
					move.tid === next.tid,
			);
			const to = traded
				? ((await getTeamInfoBySeason(next.tid, season)) ?? card.team)
				: card.team;
			another("traded", `${traded ? "Traded to" : "Now with"} ${to.name}`, {
				fact: `${row.gp} games for ${old.abbrev} in ${season}`,
				jerseyNumber: row.jerseyNumber ?? card.jerseyNumber,
				team: {
					region: old.region,
					name: old.name,
					abbrev: old.abbrev,
					colors: old.colors,
				},
				wear: { colors: old.colors, jersey: old.jersey, tid: row.tid },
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

// Rarest first: the 1/1 down to the base cards, then the cards of the other
// kinds, awards first; set order within each.
const VERSION_ORDER: string[] = [
	...CARD_TIERS.map((tier) => tier.id),
	...CARD_KINDS.map((kind) => kind.id),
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
	// One team's cards are the ones in its colors: a player it traded away
	// has a card there, and one it drafted and never played has his draft
	// card.
	const abbrev =
		tid === undefined
			? undefined
			: (await getTeamInfoBySeason(tid, season))?.abbrev;
	const cards: CardNoLook[] = [];
	for (const p of players) {
		const rows = regularRows(p, season);
		if (rows.length === 0 || rows.at(-1)!.tid < 0) {
			continue;
		}
		if (
			tid !== undefined &&
			p.draft.tid !== tid &&
			!rows.some((row) => row.tid === tid)
		) {
			continue;
		}
		const built = await buildCards(p, [season], indexes);
		cards.push(
			...(tid === undefined
				? built
				: built.filter((card) => card.team.abbrev === abbrev)),
		);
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
