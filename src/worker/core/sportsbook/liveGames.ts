import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	getLiveGate,
	liveScheduleRow,
	type LiveGate,
} from "../../util/liveGameGate.ts";
import { getLiveShown } from "../../util/liveGameShown.ts";
import { pregameTotal } from "../../views/liveGameInfo.ts";
import {
	gameSoFar,
	laterScore,
	liveStanding,
	type GameSoFar,
	type LiveBook,
} from "../../../common/liveFacts.ts";
import { liveGameOdds, type LiveGameOdds } from "../../../common/liveOdds.ts";
import type { Standing } from "../../../common/winProb.ts";
import {
	leagueAvgGameTotal,
	marginOfSpread,
} from "../../../common/sportsbookOdds.ts";
import {
	americanToImpliedProb,
	probToAmericanOnOdds,
	SPORTSBOOK_MAX_AMERICAN,
} from "../../../common/sportsbook.ts";
import { getGameSpread } from "../../../common/getGameSpread.ts";
import {
	collegeDayDate,
	isCollegeGid,
	sidOfTid,
} from "../../../common/college.ts";
import { schoolLogo } from "../../../common/collegeLogo.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type CollegeGame,
} from "../../../common/collegeTypes.ts";
import type { Game, LiveScore, Player } from "../../../common/types.ts";
import { collegeGameLine } from "../collegeLevel/efficiency.ts";
import {
	collegeNightsDated,
	shownCollegeDay,
} from "../collegeLevel/proDays.ts";
import { COLLEGE_RULES } from "../collegeLevel/rules.ts";
import { processTeam } from "../game/loadTeams.ts";
import { team } from "../index.ts";
import { bookSchools } from "./bookSchools.ts";
import { getTotalsPrior } from "./gameLines.ts";
import type { SportsbookTeamInfo } from "./getLines.ts";
import { DECIDED_PRICE, priceOdds } from "./getGameProps.ts";
import { liveScreen, type LiveScreen } from "./liveScreen.ts";

// THE BOOK ON THE GAMES BEING PLAYED LIVE.
//
// A game shown live has been played already: its row, with the final in it, is
// in the file from its tip. The lines on it are made from the screen's side of
// that: the score and the clock showing on this device, the box score up to
// them (common/liveFacts.ts reads no further), and what the teams went in
// with. Nothing here looks at how it ended, and a bet is only taken on what
// was on the screen when it was made.
//
// The moneyline, the spread and the total are formulas (common/liveOdds.ts),
// for every live game at once; the props of the one whose page is open are the
// rest of it played out by the sim (liveProps.ts).

// How far this device has seen each game: watched in 3D, it's a little ahead
// of the league's clock (ui/util/liveShown.ts), and the book is never behind
// whoever is betting.
export type LiveSeen = Record<number, LiveScore>;
const seen: LiveSeen = {};
export const noteLiveSeen = (now: LiveSeen | undefined) => {
	for (const [gid, score] of Object.entries(now ?? {})) {
		const book = liveScreen.book(Number(gid));
		if (book) {
			const was = seen[Number(gid)];
			seen[Number(gid)] = was ? laterScore(book, was, score) : score;
		}
	}
};

type LiveSide = {
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	imgURL: string | undefined;
	won: number;
	lost: number;
	ats: string;
};
// What a game went in with.
type GoingIn = {
	row: Game;
	college: boolean;
	playoffs: boolean;
	day: number;
	date: string | undefined;
	home: LiveSide;
	away: LiveSide;
	schools: SportsbookTeamInfo | undefined;
	// The pregame lines: how many points the home side was expected to win by,
	// and both sides to score.
	spread: number;
	total: number;
};

const teamsShown = async (row: Game): Promise<[LiveSide, LiveSide]> => {
	const [home, away] = liveScheduleRow(row).teams;
	const side = async (t: typeof home): Promise<LiveSide> => {
		const record = { won: t.won, lost: t.lost, ats: "" };
		if (isCollegeGid(row.gid)) {
			const sid = sidOfTid(t.tid);
			const school = await idb.cache.schools.get(sid);
			const info = g.get("schoolInfoCache")?.[sid] ?? school;
			return {
				tid: t.tid,
				abbrev: info?.abbrev ?? "",
				region: info?.region ?? "",
				name: info?.name ?? "",
				imgURL: school ? schoolLogo(school) : undefined,
				...record,
			};
		}
		const info = g.get("teamInfoCache")[t.tid];
		return {
			tid: t.tid,
			abbrev: info?.abbrev ?? "",
			region: info?.region ?? "",
			name: info?.name ?? "",
			imgURL: undefined,
			...record,
		};
	};
	return [await side(home), await side(away)];
};

const readGoingIn = async (row: Game): Promise<GoingIn | undefined> => {
	const college = isCollegeGid(row.gid);
	let posted;
	let total;
	if (college) {
		const line = await collegeGameLine(row);
		if (!line) {
			return undefined;
		}
		posted = line.spread;
		total = line.total;
	} else {
		posted = row.spread ?? 0;
		total =
			(await pregameTotal(row, await idb.cache.games.getAll())) ??
			// (Part of its season's box scores are gone.)
			leagueAvgGameTotal([], await getTotalsPrior(row.season));
	}
	const [home, away] = await teamsShown(row);
	const day = row.day ?? 0;
	return {
		row,
		college,
		playoffs: college
			? COLLEGE_POSTSEASON_KINDS.has((row as unknown as CollegeGame).kind)
			: !!row.playoffs,
		day: college ? shownCollegeDay(row.season, day) : day,
		date: college
			? collegeNightsDated(row.season)
				? collegeDayDate(row.season, day)
				: undefined
			: row.date,
		home,
		away,
		schools: college ? await bookSchools([home.tid, away.tid]) : undefined,
		spread: marginOfSpread(posted),
		total,
	};
};

// Read once, while it's live.
let goingInLid: number | undefined;
const goingIn = new Map<number, Promise<GoingIn | undefined>>();
const quotes = new Map<number, Quote[]>();
const strengths = new Map<number, Map<string, number>>();
const tipOffs = new Map<number, Promise<TipOff | undefined>>();
// (Others keep things by game too: liveProps.ts.)
const letGo: ((gid: number) => void)[] = [
	(gid) => {
		goingIn.delete(gid);
		quotes.delete(gid);
		strengths.delete(gid);
		tipOffs.delete(gid);
		delete seen[gid];
	},
];
export const onLiveGameOver = (drop: (gid: number) => void) => {
	letGo.push(drop);
};
const keepOnly = (gids: ReadonlySet<number>) => {
	const lid = g.get("lid");
	for (const gid of goingIn.keys()) {
		if (!gids.has(gid) || lid !== goingInLid) {
			for (const drop of letGo) {
				drop(gid);
			}
		}
	}
	goingInLid = lid;
};

// One of them, as it stands on the screen.
export type LiveNow = GoingIn & {
	gid: number;
	book: LiveBook;
	score: LiveScore;
	off: boolean;
	// Undefined with no clock to go by (an Elam ending).
	standing: (Standing & { secs: number; regS: number }) | undefined;
	soFar: GameSoFar | undefined;
};

const liveNow = async (
	{ gid, score, off }: ReturnType<LiveScreen["games"]>[number],
	gate: LiveGate,
): Promise<LiveNow | undefined> => {
	// (Only a game nobody here can look up: still held back, everywhere.)
	const row = gate.hidden.has(gid) ? gate.games.get(gid) : undefined;
	const book = liveScreen.book(gid);
	if (!score || !row || !book || row.teams.some((t) => t.tid < 0)) {
		return undefined;
	}
	const wentIn = await goingIn.getOrInsertComputed(gid, () =>
		readGoingIn(row).catch((error) => {
			console.error("Live game's pregame lines failed", error);
			return undefined;
		}),
	);
	if (!wentIn) {
		return undefined;
	}
	const now = seen[gid] ? laterScore(book, score, seen[gid]) : score;
	return {
		...wentIn,
		gid,
		book,
		score: now,
		off: !!off,
		standing: liveStanding(book, now),
		soFar: gameSoFar(book, now),
	};
};

export const liveGamesNow = async (): Promise<LiveNow[]> => {
	const games = __SPORT === "basketball" ? liveScreen.games() : [];
	keepOnly(new Set(games.map(({ gid }) => gid)));
	if (games.length === 0) {
		return [];
	}
	const gate = await getLiveGate();
	const now = await Promise.all(games.map((game) => liveNow(game, gate)));
	return now.filter((game) => game !== undefined);
};

// The two teams as they tipped off, for the sim: the men in the game's box
// score in the order it was played in, each with the injury and the ratings he
// had going in (one he's hurt in is in the file already).
export type TipOff = {
	sides: [any, any];
	players: [Player[], Player[]];
};
export const tipOffOf = (game: LiveNow): Promise<TipOff | undefined> =>
	tipOffs.getOrInsertComputed(game.gid, () =>
		readTipOff(game).catch((error) => {
			console.error("Live game's teams failed", error);
			return undefined;
		}),
	);
const readTipOff = async (game: LiveNow): Promise<TipOff | undefined> => {
	const shown = await getLiveShown();
	if (!shown) {
		return undefined;
	}
	const players: [Player[], Player[]] = [[], []];
	const sides = [];
	for (const i of [0, 1] as const) {
		const { tid, players: lines } = game.row.teams[i];
		for (const [rosterOrder, line] of lines.entries()) {
			const p = await idb.merged.players.get(line.pid);
			if (p) {
				players[i].push({ ...shown.player(p), tid, rosterOrder } as Player);
			}
		}
		const t = await idb.cache.teams.get(tid);
		if (!t || players[i].length === 0) {
			return undefined;
		}
		const record = { won: 0, lost: 0, tied: 0, otl: 0, cid: -1, did: -1 };
		sides.push(await processTeam(t, record, [...players[i]], game.playoffs));
	}
	return { sides: sides as [any, any], players };
};

// The men who won't be back: hurt in it, or fouled out.
const goneFrom = ({ soFar, college }: LiveNow) => {
	const limit = college
		? COLLEGE_RULES.foulsNeededToFoulOut!
		: g.get("foulsNeededToFoulOut");
	return new Set(
		(soFar?.teams ?? [])
			.flat()
			.filter(({ out, pf }) => out || (limit > 0 && pf >= limit))
			.map(({ pid }) => pid),
	);
};

// What that is worth to the home side, in points over a game.
const strengthLost = async (game: LiveNow): Promise<number> => {
	const gone = goneFrom(game);
	if (gone.size === 0) {
		return 0;
	}
	const key = [...gone].sort((a, b) => a - b).join(",");
	const known = strengths.getOrInsertComputed(game.gid, () => new Map());
	let worth: number | undefined = known.get(key);
	if (worth === undefined) {
		const tipOff = await tipOffOf(game);
		if (!tipOff) {
			return 0;
		}
		const spreadWithout = (without: ReadonlySet<number>) => {
			const [ovr0, ovr1] = ([0, 1] as const).map((i) => {
				const dressed = new Set<number>(
					tipOff.sides[i].player
						.filter((p: any) => !p.injured && !without.has(p.pid))
						.map((p: any) => p.pid),
				);
				return team.ovr(
					tipOff.players[i]
						.filter((p) => dressed.has(p.pid))
						.map((p) => {
							const { ovr, ovrs, pos } = p.ratings.at(-1)!;
							return { value: p.value, ratings: { ovr, ovrs, pos } };
						}) as any,
					{ playoffs: game.playoffs },
				);
			});
			return getGameSpread({
				ovr0,
				ovr1,
				homeCourtAdvantage: 0,
				neutralSite: true,
				numPeriods: g.get("numPeriods"),
				quarterLength: g.get("quarterLength"),
				playoffs: game.playoffs,
			})!;
		};
		worth = spreadWithout(gone) - spreadWithout(new Set());
		known.set(key, worth);
	}
	return worth;
};

// Whose ball it is only counts at the end: before that, the moneyline would
// come and go with every possession.
const BALL_COUNTS_S = 120;

export const oddsNow = async (
	game: LiveNow,
): Promise<LiveGameOdds | undefined> => {
	const { standing, score, spread, total } = game;
	if (!standing) {
		return undefined;
	}
	return liveGameOdds({
		...standing,
		ball: standing.secs > BALL_COUNTS_S ? 0.5 : standing.ball,
		spread: spread + (await strengthLost(game)),
		points: score.pts[0] + score.pts[1],
		total,
	});
};

// (The hold on the odds: a big lead is still something to bet at.)
const MONEYLINE_HOLD = 0.09;
const priceMoneyline = (prob: number) =>
	probToAmericanOnOdds(prob, {
		vig: MONEYLINE_HOLD,
		maxAmerican: SPORTSBOOK_MAX_AMERICAN,
	});

export type LiveMarkets = {
	moneyline?: { home: number; away: number };
	spread?: { line: number; home: number; away: number };
	total?: { line: number; over: number; under: number };
};
const marketsOf = (
	{ win, spread, total }: LiveGameOdds,
	// (An Elam ending is still to come: how long is left, and how it ends, the
	// clock doesn't say.)
	elam: boolean,
): LiveMarkets => {
	const moneyline = {
		home: priceMoneyline(win),
		away: priceMoneyline(1 - win),
	};
	return {
		...(Math.min(moneyline.home, moneyline.away) > DECIDED_PRICE
			? { moneyline }
			: {}),
		...(spread && !elam
			? {
					spread: {
						line: -spread.line + 0,
						home: priceOdds(spread.cover),
						away: priceOdds(1 - spread.cover),
					},
				}
			: {}),
		...(total && !elam
			? {
					total: {
						line: total.line,
						over: priceOdds(total.over),
						under: priceOdds(1 - total.over),
					},
				}
			: {}),
	};
};

// What has been on the screen.
type Quote = { at: number; markets: LiveMarkets };
const QUOTE_MS = 10_000;

const overNow = ({ standing }: LiveNow) =>
	!!standing && standing.secs <= 0 && standing.margin !== 0;

export const quoteNow = async (
	game: LiveNow,
): Promise<{ odds: LiveGameOdds | undefined; markets: LiveMarkets }> => {
	if (game.off || overNow(game)) {
		return { odds: undefined, markets: {} };
	}
	const odds = await oddsNow(game);
	const markets = odds ? marketsOf(odds, !game.college && !!g.get("elam")) : {};
	const at = Date.now();
	quotes.set(game.gid, [
		...(quotes.get(game.gid) ?? []).filter((quote) => at - quote.at < QUOTE_MS),
		{ at, markets },
	]);
	return { odds, markets };
};

export const liveGameShown = ({
	gid,
	day,
	date,
	row,
	home,
	away,
	schools,
}: LiveNow) => ({
	gid,
	day,
	date,
	tip: row.tip,
	home,
	away,
	schools,
	live: true as const,
});
export type LiveLine = ReturnType<typeof liveGameShown> &
	LiveMarkets & {
		// Nothing to bet on for now.
		suspended: boolean;
	};

// Every live game's moneyline, spread and total (pro, or college).
export const liveLines = async (college: boolean): Promise<LiveLine[]> => {
	const out: LiveLine[] = [];
	for (const game of await liveGamesNow()) {
		if (game.college === college) {
			const { markets } = await quoteNow(game);
			out.push({
				...liveGameShown(game),
				...markets,
				suspended: Object.keys(markets).length === 0,
			});
		}
	}
	return out;
};

// WHAT THE BOOK TAKES. A line somebody taps is a moment old, and with a basket
// every few seconds has often moved by then. One that was up a moment ago still
// goes while it's fair to both: its price no better than the chance of it is
// now, and not so much worse that nobody would want it any more.
const WORSE = 0.1;
const WORSE_TIMES = 3;
export const stillTaken = ({
	americanOdds,
	price,
	was,
	chance,
}: {
	americanOdds: number;
	// What it's up at now, and has been, at its line.
	price: number | undefined;
	was: readonly (number | undefined)[];
	// How likely it is now (undefined: its market is down).
	chance: number | undefined;
}): boolean => {
	const pricedAt = americanToImpliedProb(americanOdds) + 1e-9;
	const takes = (up: number | undefined) =>
		up !== undefined && pricedAt >= americanToImpliedProb(up);
	return (
		takes(price) ||
		(chance !== undefined &&
			chance <= pricedAt &&
			chance >= pricedAt - WORSE &&
			chance >= pricedAt / WORSE_TIMES &&
			was.some(takes))
	);
};

// The same for the moneyline, spread or total. `priceIn`: its price among some
// markets, if it's there at that line.
export const quoteStands = async (
	game: LiveNow,
	americanOdds: number,
	priceIn: (markets: LiveMarkets) => number | undefined,
	chance: (odds: LiveGameOdds) => number | undefined,
): Promise<"stands" | "moved" | "gone"> => {
	const { markets, odds } = await quoteNow(game);
	if (!odds || Object.keys(markets).length === 0) {
		return "gone";
	}
	return stillTaken({
		americanOdds,
		price: priceIn(markets),
		was: quotes.get(game.gid)!.map((quote) => priceIn(quote.markets)),
		chance: chance(odds),
	})
		? "stands"
		: "moved";
};
