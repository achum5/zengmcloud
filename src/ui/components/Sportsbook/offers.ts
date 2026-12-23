import type { SportsbookMarket, View } from "../../../common/types.ts";
import {
	formatAmerican,
	type SportsbookTab,
} from "../../../common/sportsbook.ts";

// WHAT THE BOOK OFFERS, as data: every price on a page is an offer with a key
// of its own, drawn by its cell (PriceCell.tsx) and followed by the slip
// (followed.ts) while it moves.

export type Offer = {
	key: string;
	market: SportsbookMarket;
	odds: number;
	// "O 210.5", over the price: none on a bet with no number to it.
	line?: string;
	// Its bet, by name: "Over 210.5", then what it's on, "MXC @ ATL".
	title: string;
	sub: string;
};

export type Offers = Map<string, Offer>;

export const signed = (n: number) =>
	n === 0 ? "PK" : n > 0 ? `+${n}` : `${n}`;

export const offerText = (offer: Offer) =>
	`${offer.title} ${formatAmerican(offer.odds)}`;

type Side = "home" | "away";

type BookGame = {
	gid: number;
	home: { tid: number; abbrev: string };
	away: { tid: number; abbrev: string };
	// (Live, any of them can be off the board for a while, or all of them.)
	spread?: { line: number; home: number; away: number };
	total?: { line: number; over: number; under: number };
	moneyline?: { home: number; away: number };
	suspended?: boolean;
};

export type GameOffers = Record<
	Side,
	{ spread?: Offer; total?: Offer; moneyline?: Offer }
>;

export const matchup = (game: Pick<BookGame, "home" | "away">) =>
	`${game.away.abbrev} @ ${game.home.abbrev}`;

export const gameOffers = (game: BookGame): GameOffers => {
	const { gid, spread, total, moneyline } = game;
	const sub = matchup(game);
	const of = (side: Side) => {
		if (game.suspended) {
			return {};
		}
		const { abbrev, tid } = game[side];
		const line = spread && (side === "home" ? spread.line : 0 - spread.line);
		// (The over is the visitors' row's, the under the home team's.)
		const ou = side === "away" ? "over" : "under";
		return {
			spread:
				spread && line !== undefined
					? {
							key: `sp-${gid}-${tid}`,
							market: { type: "gameSpread" as const, gid, pickTid: tid, line },
							odds: spread[side],
							line: signed(line),
							title: `${abbrev} ${signed(line)}`,
							sub,
						}
					: undefined,
			total: total
				? {
						key: `tot-${gid}-${ou}`,
						market: {
							type: "gameTotal" as const,
							gid,
							side: ou as "over" | "under",
							line: total.line,
						},
						odds: total[ou],
						line: `${ou === "over" ? "O" : "U"} ${total.line}`,
						title: `${ou === "over" ? "Over" : "Under"} ${total.line}`,
						sub,
					}
				: undefined,
			moneyline: moneyline
				? {
						key: `ml-${gid}-${tid}`,
						market: { type: "gameMoneyline" as const, gid, pickTid: tid },
						odds: moneyline[side],
						title: `${abbrev} ML`,
						sub,
					}
				: undefined,
		};
	};
	return { away: of("away"), home: of("home") };
};

// --- A playoff series ----------------------------------------------------------

type BookSeries = View<"sportsbook">["board"]["series"][number];

export type SeriesOffers = Record<
	Side,
	{
		spread?: Offer;
		games?: Offer;
		winner?: Offer;
		// By how many games it takes.
		exact: Map<number, Offer>;
	}
>;

export const seriesOffers = (
	series: BookSeries,
	season: number,
): SeriesOffers => {
	const { exact, games, nextGid, spread, tids, winner } = series;
	const sub = `${series.home.abbrev} vs ${series.away.abbrev} series`;
	const id = tids.join("-");
	const market = (
		pick: Extract<SportsbookMarket, { type: "series" }>["pick"],
	) => ({
		type: "series" as const,
		season,
		tids,
		pick,
		...(nextGid === undefined ? {} : { nextGid }),
	});
	const of = (side: Side) => {
		const { abbrev, tid } = series[side];
		const line = spread && (side === "home" ? spread.line : -spread.line);
		// (As a game's: the over is the top row's.)
		const ou = side === "away" ? "over" : "under";
		return {
			spread:
				spread && line !== undefined
					? {
							key: `srs-${id}-${tid}`,
							market: market({ on: "spread", tid, line }),
							odds: spread[side],
							line: signed(line),
							title: `${abbrev} ${signed(line)} games`,
							sub,
						}
					: undefined,
			games: games
				? {
						key: `srg-${id}-${ou}`,
						market: market({ on: "games", side: ou, line: games.line }),
						odds: games[ou],
						line: `${ou === "over" ? "O" : "U"} ${games.line}`,
						title: `${ou === "over" ? "Over" : "Under"} ${games.line} games`,
						sub,
					}
				: undefined,
			winner: winner
				? {
						key: `srw-${id}-${tid}`,
						market: market({ on: "winner", tid }),
						odds: winner[side],
						title: `${abbrev} to win`,
						sub,
					}
				: undefined,
			exact: new Map(
				exact
					.filter((result) => result.tid === tid)
					.map((result) => [
						result.games,
						{
							key: `srx-${id}-${tid}-${result.games}`,
							market: market({ on: "exact", tid, games: result.games }),
							odds: result.americanOdds,
							title: `${abbrev} in ${result.games}`,
							sub,
						},
					]),
			),
		};
	};
	return { away: of("away"), home: of("home") };
};

// --- Futures and awards --------------------------------------------------------

export type MarketRow = {
	key: string;
	tid: number;
	// A man's, for an award: else the team's.
	pid?: number;
	name: string;
	// (None: locked.)
	offers: (Offer | undefined)[];
};

export type Market = {
	key: string;
	title: string;
	rows: MarketRow[];
};

export type AwardSection = { title: string; markets: Market[] };

type Board = View<"sportsbook">["board"];
type TeamRow = {
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	americanOdds: number;
};
type PlayerRow = {
	pid: number;
	tid: number;
	name: string;
	americanOdds: number;
};

const teamMarket = (
	key: string,
	title: string,
	rows: TeamRow[],
	market: (tid: number) => SportsbookMarket,
	abbrevOf: (tid: number) => string,
): Market => ({
	key,
	title,
	rows: rows.map((r) => ({
		key: `${key}-${r.tid}`,
		tid: r.tid,
		name: `${r.region} ${r.name}`,
		offers: [
			{
				key: `${key}-${r.tid}`,
				market: market(r.tid),
				odds: r.americanOdds,
				title: abbrevOf(r.tid),
				sub: title,
			},
		],
	})),
});

const playerMarket = (
	key: string,
	title: string,
	rows: PlayerRow[],
	market: (pid: number) => SportsbookMarket,
): Market => ({
	key,
	title,
	rows: rows.map((r) => ({
		key: `${key}-${r.pid}`,
		tid: r.tid,
		pid: r.pid,
		name: r.name,
		offers: [
			{
				key: `${key}-${r.pid}`,
				market: market(r.pid),
				odds: r.americanOdds,
				title: r.name,
				sub: title,
			},
		],
	})),
});

export const futuresMarkets = (
	board: Board,
	{
		abbrevOf,
		college,
		season,
	}: {
		abbrevOf: (tid: number) => string;
		college: boolean;
		season: number;
	},
) => {
	const { names } = board;
	const winsTitle = college ? "Regular season wins" : "Season wins";
	return {
		title: teamMarket(
			"champ",
			names?.championship ?? "Championship",
			board.championship,
			(tid) => ({ type: "champion", pickTid: tid, season }),
			abbrevOf,
		),
		finalFour: teamMarket(
			"ff",
			names?.finalFour ?? "Final Four",
			board.finalFour,
			(tid) => ({ type: "finalFour", pickTid: tid, season }),
			abbrevOf,
		),
		conferences: board.conferences.map((conf) => ({
			cid: conf.cid,
			market: teamMarket(
				`conf${conf.cid}`,
				`${conf.name} ${names?.confSuffix ?? "Winner"}`,
				conf.teams,
				(tid) => ({ type: "conf", pickTid: tid, cid: conf.cid, season }),
				abbrevOf,
			),
		})),
		divisions: board.divisions.map((div) => ({
			did: div.did,
			market: teamMarket(
				`div${div.did}`,
				`${div.name} ${names?.divSuffix ?? "Winner"}`,
				div.teams,
				(tid) => ({ type: "div", pickTid: tid, did: div.did, season }),
				abbrevOf,
			),
		})),
		wins: {
			key: "wins",
			title: winsTitle,
			rows: board.winTotals.map((t) => ({
				key: `wins-${t.tid}`,
				tid: t.tid,
				name: `${t.region} ${t.name}`,
				offers: (["over", "under"] as const).map((side) => ({
					key: side === "over" ? `wto-${t.tid}` : `wtu-${t.tid}`,
					market: {
						type: "winTotal" as const,
						pickTid: t.tid,
						side,
						line: t.line,
						season,
					},
					odds: t[side],
					line: `${side === "over" ? "O" : "U"} ${t.line}`,
					title: `${abbrevOf(t.tid)} ${side === "over" ? "Over" : "Under"} ${t.line}`,
					sub: winsTitle,
				})),
			})),
		} satisfies Market,
	};
};

export const awardSections = (board: Board, season: number): AwardSection[] => {
	const { names } = board;
	const tiers = (
		title: string,
		key: string,
		type: "allLeagueTeam" | "allDefensiveTeam",
		teams: Board["allLeague"],
	) => ({
		title,
		markets: teams.map((t) =>
			playerMarket(`${key}-${t.tier}`, t.title, t.candidates, (pid) => ({
				type,
				pid,
				tier: t.tier as 1 | 2 | 3,
				season,
			})),
		),
	});
	return [
		{
			title: "Player Awards",
			markets: board.awards.map((race) =>
				playerMarket(`aw-${race.award}`, race.name, race.candidates, (pid) => ({
					type: "award",
					award: race.award,
					pid,
					season,
				})),
			),
		},
		{
			title: "All-Star Team",
			markets: [
				playerMarket("as", "Makes the All-Star Team", board.allStar, (pid) => ({
					type: "allStarTeam",
					pid,
					season,
				})),
			],
		},
		tiers(
			names?.allLeague ?? "All-League Team",
			"al",
			"allLeagueTeam",
			board.allLeague,
		),
		tiers(
			names?.allDefensive ?? "All-Defensive Team",
			"ad",
			"allDefensiveTeam",
			board.allDefensive,
		),
		{
			title: names?.allRookie ?? "All-Rookie Team",
			markets: [
				playerMarket(
					"ar",
					names?.allRookieCard ?? "Makes the All-Rookie Team",
					board.allRookie,
					(pid) => ({ type: "allRookieTeam", pid, season }),
				),
			],
		},
	]
		.map((section) => ({
			...section,
			markets: section.markets.filter(({ rows }) => rows.length > 0),
		}))
		.filter(({ markets }) => markets.length > 0);
};

// --- One game's props ------------------------------------------------------------

export const PLAYER_PROPS: { key: string; label: string; long: string }[] = [
	{ key: "pts", label: "Points", long: "Points" },
	{ key: "trb", label: "Rebounds", long: "Rebounds" },
	{ key: "ast", label: "Assists", long: "Assists" },
	{ key: "tp", label: "Threes", long: "3-Pointers Made" },
	{
		key: "pra",
		label: "P+R+A",
		long: "Points + Rebounds + Assists",
	},
	{ key: "pr", label: "P+R", long: "Points + Rebounds" },
	{ key: "pa", label: "P+A", long: "Points + Assists" },
	{ key: "stl", label: "Steals", long: "Steals" },
	{ key: "blk", label: "Blocks", long: "Blocks" },
	{ key: "tov", label: "Turnovers", long: "Turnovers" },
];

const TEAM_PROPS: Record<string, string> = {
	pts: "Points",
	trb: "Rebounds",
	ast: "Assists",
	tp: "3-Pointers Made",
};

type GameBoard = NonNullable<View<"sportsbookGame">["board"]>;
type BoardSide = GameBoard["home"];
type PropRow = BoardSide["players"][number]["props"][number];

export type PropOffers = {
	key: string;
	pid?: number;
	name: string;
	// What he has already, in a game that's on.
	now?: number;
	offers: (Offer | undefined)[];
};

const SIDES = ["over", "under"] as const;

const overUnder = (
	row: PropRow,
	suspended: boolean | undefined,
	of: (
		side: (typeof SIDES)[number],
		word: string,
	) => Pick<Offer, "key" | "market" | "title" | "sub">,
) =>
	SIDES.map((side): Offer | undefined => {
		return suspended
			? undefined
			: {
					...of(side, `${side === "over" ? "Over" : "Under"} ${row.line}`),
					odds: row[side],
					line: `${side === "over" ? "O" : "U"} ${row.line}`,
				};
	});

const placeOf = ({ line, opened }: PropRow) => opened ?? line;

export const gamePropOffers = (board: GameBoard) => {
	const { gid } = board;
	const sub = matchup(board);
	const { suspended } = board;
	const milestone = (
		p: BoardSide["players"][number],
		which: "dd" | "td",
	): Offer | undefined => {
		const odds = which === "dd" ? p.doubleDouble : p.tripleDouble;
		return odds === undefined || suspended
			? undefined
			: {
					key: `pm-${gid}-${p.pid}-${which}`,
					market: {
						type: "playerMilestone",
						gid,
						pid: p.pid,
						milestone: which,
					},
					odds,
					title: `${p.name} ${which === "dd" ? "Double-Double" : "Triple-Double"}`,
					sub,
				};
	};
	const side = (t: BoardSide) => ({
		stats: Object.fromEntries(
			PLAYER_PROPS.map(({ key, long }) => [
				key,
				t.players
					.flatMap((p) => {
						const row = p.props.find(({ stat }) => stat === key);
						return row ? [{ p, row }] : [];
					})
					// (Live, in the order it opened in: they'd change places under a
					// finger.)
					.sort(({ row: a }, { row: b }) => placeOf(b) - placeOf(a))
					.map(({ p, row }): PropOffers => ({
						key: `${key}-${p.pid}`,
						pid: p.pid,
						name: p.name,
						now: row.now,
						offers: overUnder(row, suspended, (ou, word) => ({
							key: `pp-${gid}-${p.pid}-${key}-${ou}`,
							market: {
								type: "playerProp",
								gid,
								pid: p.pid,
								stat: key as any,
								side: ou,
								line: row.line,
							},
							title: `${p.name} ${word} ${long}`,
							sub,
						})),
					})),
			]),
		) as Record<string, PropOffers[]>,
		milestones: t.players.map((p): PropOffers => ({
			key: `ms-${p.pid}`,
			pid: p.pid,
			name: p.name,
			offers: [milestone(p, "dd"), milestone(p, "td")],
		})),
		team: t.teamProps.map((row): PropOffers => {
			const label = TEAM_PROPS[row.stat] ?? row.stat;
			return {
				key: `tp-${t.tid}-${row.stat}`,
				name: label,
				now: row.now,
				offers: overUnder(row, suspended, (ou, word) => ({
					key: `tp-${gid}-${t.tid}-${row.stat}-${ou}`,
					market: {
						type: "teamGameProp",
						gid,
						tid: t.tid,
						stat: row.stat as any,
						side: ou,
						line: row.line,
					},
					title: `${t.abbrev} ${word} Team ${label}`,
					sub,
				})),
			};
		}),
	});
	const overtime: Offer | undefined =
		board.overtime === undefined || suspended
			? undefined
			: {
					key: `gp-${gid}-overtime`,
					market: { type: "gameProp", gid, prop: "overtime" },
					odds: board.overtime,
					title: "Overtime",
					sub,
				};
	return { away: side(board.away), home: side(board.home), overtime };
};

// --- Every offer on a page, for its slip -------------------------------------------

export const offersOf = (
	lists: Iterable<Iterable<Offer | undefined>>,
): Offers => {
	const all: Offers = new Map();
	for (const list of lists) {
		for (const offer of list) {
			if (offer) {
				all.set(offer.key, offer);
			}
		}
	}
	return all;
};

export const TAB_NAMES: Record<SportsbookTab, string> = {
	games: "Games",
	series: "Series",
	futures: "Futures",
	awards: "Awards",
	mybets: "My Bets",
	leaguebets: "League Bets",
};
