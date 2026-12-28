import { PHASE } from "../../../common/constants.ts";
import { legacyAwardPids } from "../../util/legacyAwards.ts";
import { g, local, lock, sim, toUI, logEvent } from "../../util/index.ts";
import { idb } from "../../db/index.ts";
import {
	americanToDecimal,
	decimalToAmerican,
	formatSportsbookMoney,
	marketGid,
	parlayConflict,
	SPORTSBOOK_PRESEASON_GRANT,
} from "../../../common/sportsbook.ts";
import { allRookieSpots, getLines } from "./getLines.ts";
import { getGameProps } from "./getGameProps.ts";
import { getSyncEngine } from "../sync/engineHolder.ts";
import {
	linksOf,
	parlayDecimalOdds,
	parlayName,
	type ParlayLinks,
	type PricedLeg,
} from "../../../common/sameGameParlay.ts";
import { parlayLinksStand } from "./parlayLinks.ts";
import type {
	Conditions,
	SportsbookBet,
	SportsbookBetLeg,
	SportsbookGameRef,
	SportsbookMarket,
} from "../../../common/types.ts";
import { team } from "../index.ts";
import { orderTeams } from "../../util/orderTeams.ts";
import { isCollegeGid, isSchoolTid } from "../../../common/college.ts";
import {
	ALL_FRESHMAN_SPOTS,
	collegeBettorTid,
	collegeUserTids,
	getCollegeLines,
} from "./collegeLines.ts";
import { resolveCollegeMarket } from "./collegeBets.ts";
import { walletShown } from "./liveHold.ts";
import {
	paid,
	SPORTSBOOK_HISTORY_LIMIT,
} from "../../../common/sportsbookWallets.ts";
import { sameSeries } from "../../../common/seriesBets.ts";
import { gradeSeries, withDecidingGame } from "./seriesBets.ts";
import { seriesBoardOdds } from "./seriesLines.ts";
import { checkLiveBet } from "./liveBets.ts";
import { getLiveGate } from "../../util/liveGameGate.ts";

// Every mutating sportsbook operation (place/cancel/settle) reads a team's
// `sportsbook` object from idb.cache (a LIVE reference, not a copy - see
// Cache._get/_getAll), mutates it, and does a whole-object overwrite at the
// end. If two of these ever run concurrently on this worker - a nightly
// settle firing at the same moment as a bet click, or a sim's settle
// overlapping the Sportsbook page's own catch-up settle - they interleave
// their reads and clobber each other's writes: a bet can be double-paid (both
// calls credit it), or a payout can vanish (whichever call's stale snapshot
// writes LAST wins outright, silently dropping the other's credit and putting
// an already-settled bet back in `bets` as still-open). This was the root
// cause of "payouts sometimes don't pay out" and "money resets".
//
// Fix: serialize every place/cancel/settle through one FIFO queue, so each
// runs to completion (its full read-modify-write) before the next starts.
// Nothing here calls back into another locked operation, so there's no
// deadlock risk - just a queue.
let sportsbookQueue: Promise<unknown> = Promise.resolve();
const withSportsbookLock = <T>(fn: () => Promise<T>): Promise<T> => {
	const run = sportsbookQueue.then(fn, fn);
	// Keep the chain alive even if `fn` throws, so one failed bet can never
	// wedge every later one.
	sportsbookQueue = run.then(
		() => undefined,
		() => undefined,
	);
	return run;
};

// Bring a team's wallet into existence (a league imported mid-season, before
// its first preseason grant, is treated as already holding the standard grant).
const ensureWallet = (t: any) => {
	if (!t.sportsbook) {
		t.sportsbook = {
			balance: SPORTSBOOK_PRESEASON_GRANT,
			bets: [],
			history: [],
		};
	}
	if (!t.sportsbook.bets) {
		t.sportsbook.bets = [];
	}
	if (!t.sportsbook.history) {
		t.sportsbook.history = [];
	}
	return t.sportsbook;
};

const nextBetID = (sb: { bets: SportsbookBet[]; history: SportsbookBet[] }) => {
	let max = 0;
	for (const bet of [...sb.bets, ...sb.history]) {
		if (bet.betID > max) {
			max = bet.betID;
		}
	}
	return max + 1;
};

// The house never gives a better price than its current board. An honest
// client sends the board's own price, to the dollar - there is nothing to
// round - so anything better is refused outright. (This was a 2% allowance,
// which only ever helped an edited request: the bet was stored at the claimed
// price, and the 2% compounded on every leg of a parlay.) This closes the
// stale-line hole too, where a bet placed after a game simmed (but before the
// page refreshed) would be free money.
const oddsOk = (claimed: number, board: number) =>
	americanToDecimal(claimed) <= americanToDecimal(board) + 1e-9;

const LINE_MOVED = "That line has moved.";
const LINE_GONE = "That market is no longer available.";

// Per-game prop markets are validated against getGameProps(gid), NOT the
// whole-league getLines() board - computing every player/team prop for every
// upcoming game on every bet placement would be needlessly expensive. Same
// principle (a freshly re-derived, deterministic board an honest client
// always matches), just scoped to one game.
const validatePropAgainstBoard = async (
	market: Extract<
		SportsbookMarket,
		{ type: "playerProp" | "playerMilestone" | "teamGameProp" | "gameProp" }
	>,
	americanOdds: number,
) => {
	const board = await getGameProps(market.gid);
	if (!board) {
		throw new Error(LINE_GONE);
	}

	const playerOf = (pid: number) =>
		[...board.home.players, ...board.away.players].find((p) => p.pid === pid);

	if (market.type === "playerProp") {
		const player = playerOf(market.pid);
		const row = player?.props.find((p) => p.stat === market.stat);
		if (!player || !row) {
			throw new Error(LINE_GONE);
		}
		const boardOdds = market.side === "over" ? row.over : row.under;
		if (market.line !== row.line || !oddsOk(americanOdds, boardOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "playerMilestone") {
		const player = playerOf(market.pid);
		const boardOdds =
			market.milestone === "dd" ? player?.doubleDouble : player?.tripleDouble;
		if (boardOdds === undefined) {
			throw new Error(LINE_GONE);
		}
		if (!oddsOk(americanOdds, boardOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "teamGameProp") {
		const teamProps =
			market.tid === board.home.tid
				? board.home.teamProps
				: market.tid === board.away.tid
					? board.away.teamProps
					: undefined;
		const row = teamProps?.find((p) => p.stat === market.stat);
		if (!row) {
			throw new Error(LINE_GONE);
		}
		const boardOdds = market.side === "over" ? row.over : row.under;
		if (market.line !== row.line || !oddsOk(americanOdds, boardOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	// gameProp (overtime)
	if (board.overtime === undefined || !oddsOk(americanOdds, board.overtime)) {
		throw new Error(LINE_GONE);
	}
};

// Validate a bet against the CURRENT board, server-side. The board is
// deterministic for a given league state, so an honest client matches exactly;
// anything that doesn't (stale page, simmed game, edited request) is refused.
const validateAgainstBoard = async (
	market: SportsbookMarket,
	americanOdds: number,
	// A school's wallet bets on the college book (collegeLines.ts), a pro
	// team's on the pros'.
	college = false,
	// (See checkLiveBet.)
	held?: Parameters<typeof checkLiveBet>[2],
) => {
	if ("gid" in market && isCollegeGid(market.gid) !== college) {
		throw new Error(LINE_GONE);
	}
	// A game being played live, on the lines it has now (liveGames.ts).
	const live = await checkLiveBet(market, americanOdds, held);
	if (live === "stands") {
		return;
	}
	if (live) {
		throw new Error(live === "moved" ? LINE_MOVED : LINE_GONE);
	}
	if (
		market.type === "playerProp" ||
		market.type === "playerMilestone" ||
		market.type === "teamGameProp" ||
		market.type === "gameProp"
	) {
		return validatePropAgainstBoard(market, americanOdds);
	}

	// Every market off the season board is THIS season's - whatever the request
	// says. Taken on trust, a bet on last season's champion at this season's
	// price went through and settled at once against a result already known.
	if ("season" in market) {
		market.season = g.get("season");
	}

	const board = college ? await getCollegeLines() : await getLines();

	if (
		market.type === "gameMoneyline" ||
		market.type === "gameSpread" ||
		market.type === "gameTotal"
	) {
		const game = board.games.find((gm) => gm.gid === market.gid);
		if (!game) {
			throw new Error(LINE_GONE); // already played, or not on the board
		}
		// Remember the matchup and day, so the bet can still be graded if the
		// schedule row is reissued under another gid (see findGameForMarket).
		market.homeTid = game.home.tid;
		market.awayTid = game.away.tid;
		market.day = game.day;
		if (market.type === "gameMoneyline") {
			const boardOdds =
				market.pickTid === game.home.tid
					? game.moneyline.home
					: market.pickTid === game.away.tid
						? game.moneyline.away
						: undefined;
			if (boardOdds === undefined) {
				throw new Error(LINE_GONE);
			}
			if (!oddsOk(americanOdds, boardOdds)) {
				throw new Error(LINE_MOVED);
			}
			return;
		}
		if (market.type === "gameSpread") {
			const isHome = market.pickTid === game.home.tid;
			const isAway = market.pickTid === game.away.tid;
			if (!isHome && !isAway) {
				throw new Error(LINE_GONE);
			}
			const boardLine = isHome ? game.spread.line : -game.spread.line;
			const boardOdds = isHome ? game.spread.home : game.spread.away;
			if (market.line !== boardLine || !oddsOk(americanOdds, boardOdds)) {
				throw new Error(LINE_MOVED);
			}
			return;
		}
		// gameTotal
		const boardOdds =
			market.side === "over" ? game.total.over : game.total.under;
		if (market.line !== game.total.line || !oddsOk(americanOdds, boardOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "series") {
		const row = board.series.find(({ tids }) => sameSeries(tids, market.tids));
		if (!row) {
			throw new Error(LINE_GONE);
		}
		// (As the board has the series, whatever the request says.)
		market.tids = row.tids;
		delete market.decidedGid;
		delete market.nextGid;
		if (row.nextGid !== undefined) {
			market.nextGid = row.nextGid;
		}
		const boardOdds = seriesBoardOdds(row, row.tids, market.pick);
		if (boardOdds === undefined || !oddsOk(americanOdds, boardOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "champion") {
		const row = board.championship.find((r) => r.tid === market.pickTid);
		if (!row) {
			throw new Error(LINE_GONE);
		}
		if (!oddsOk(americanOdds, row.americanOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "finalFour") {
		const row = board.finalFour.find((r) => r.tid === market.pickTid);
		if (!row) {
			throw new Error(LINE_GONE);
		}
		if (!oddsOk(americanOdds, row.americanOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "conf") {
		const row = board.conferences
			.find((c) => c.cid === market.cid)
			?.teams.find((r) => r.tid === market.pickTid);
		if (!row) {
			throw new Error(LINE_GONE);
		}
		if (!oddsOk(americanOdds, row.americanOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "div") {
		const row = board.divisions
			.find((d) => d.did === market.did)
			?.teams.find((r) => r.tid === market.pickTid);
		if (!row) {
			throw new Error(LINE_GONE);
		}
		if (!oddsOk(americanOdds, row.americanOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "winTotal") {
		const row = board.winTotals.find((r) => r.tid === market.pickTid);
		if (!row) {
			throw new Error(LINE_GONE);
		}
		const boardOdds = market.side === "over" ? row.over : row.under;
		if (market.line !== row.line || !oddsOk(americanOdds, boardOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "award") {
		const row = board.awards
			.find((race) => race.award === market.award)
			?.candidates.find((c) => c.pid === market.pid);
		if (!row) {
			throw new Error(LINE_GONE);
		}
		if (!oddsOk(americanOdds, row.americanOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "allStarTeam") {
		const row = board.allStar.find((c) => c.pid === market.pid);
		if (!row) {
			throw new Error(LINE_GONE);
		}
		if (!oddsOk(americanOdds, row.americanOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "allLeagueTeam" || market.type === "allDefensiveTeam") {
		const tiers =
			market.type === "allLeagueTeam" ? board.allLeague : board.allDefensive;
		const row = tiers
			.find((t) => t.tier === market.tier)
			?.candidates.find((c) => c.pid === market.pid);
		if (!row) {
			throw new Error(LINE_GONE);
		}
		if (!oddsOk(americanOdds, row.americanOdds)) {
			throw new Error(LINE_MOVED);
		}
		return;
	}

	if (market.type === "allRookieTeam") {
		const row = board.allRookie.find((c) => c.pid === market.pid);
		if (!row) {
			throw new Error(LINE_GONE);
		}
		if (!oddsOk(americanOdds, row.americanOdds)) {
			throw new Error(LINE_MOVED);
		}
	}
};

const pricedLeg = ({
	americanOdds,
	market,
}: Pick<SportsbookBetLeg, "americanOdds" | "market">): PricedLeg => ({
	americanOdds,
	gid: marketGid(market),
});

type BetPick = {
	market: SportsbookMarket;
	stake: number;
	americanOdds: number;
	label: string;
};

// Place a bet slip from a user team's wallet, as ONE atomic operation: every
// pick is validated against a single fresh board snapshot and the stake is
// checked against the balance BEFORE anything is written, so a bad leg can
// never leave earlier legs already placed with money already spent. Throws with
// a user-facing message (and commits nothing) on any invalid pick.
//
// Two modes:
//   - Straight (default): each pick becomes its own bet, staked individually.
//   - Parlay: all picks combine into ONE bet with one `stake`; every leg must
//     win. Picks from one game are priced together (sameGameParlay.ts, with the
//     `links` the page got from quoteParlayLinks), and the games multiply. Legs
//     that can't all win are rejected.
export const placeBetSlip = async ({
	tid,
	picks,
	parlay,
	links,
	stake,
}: {
	tid: number;
	picks: BetPick[];
	parlay?: boolean;
	links?: ParlayLinks;
	stake?: number;
}) =>
	withSportsbookLock(async () => {
		// This device's own team. (In a room every friend's team is a user team
		// too, so "a user team" would let one device bet another's money.)
		// Or the school it coaches, on the college book.
		const college = isSchoolTid(tid);
		if (tid !== (college ? collegeBettorTid() : g.get("userTid"))) {
			throw new Error("You can only bet from your own team.");
		}
		if (picks.length === 0) {
			throw new Error("Enter a stake.");
		}

		// Every pick must match a market currently on the board, at odds no better
		// than the board's. Rejects stale lines (a game that simmed since the page
		// loaded) before any money moves.
		// (A game at a time: each is played out once.)
		const held = new Map();
		for (const onGame of Map.groupBy(picks, ({ market }) =>
			marketGid(market),
		).values()) {
			for (const pick of onGame) {
				await validateAgainstBoard(
					pick.market,
					pick.americanOdds,
					college,
					held,
				);
			}
		}

		const t = await idb.cache.teams.get(tid);
		if (!t) {
			throw new Error("Team not found.");
		}
		const sb = ensureWallet(t);
		let nextID = nextBetID(sb);
		let placed: SportsbookBet[];
		let totalStake: number;

		if (parlay) {
			if (picks.length < 2) {
				throw new Error("A parlay needs at least 2 picks.");
			}
			const conflict = parlayConflict(
				picks.map((p) => p.market),
				{
					names: picks.map((p) => p.label.split(" — ")[0]!),
					...(college
						? { allStarRosterSize: 0, allRookieSpots: ALL_FRESHMAN_SPOTS }
						: {
								allStarRosterSize: g.get("allStarNum") * 2,
								allRookieSpots: allRookieSpots(),
							}),
				},
			);
			if (conflict) {
				throw new Error(conflict);
			}
			if (!Number.isFinite(stake) || (stake ?? 0) <= 0) {
				throw new Error("Enter a stake.");
			}
			totalStake = stake!;
			const markets = picks.map((p) => p.market);
			if (!(await parlayLinksStand(markets, links))) {
				throw new Error(LINE_MOVED);
			}
			const combined = parlayDecimalOdds(picks.map(pricedLeg), links);
			const legs: SportsbookBetLeg[] = picks.map((p) => ({
				market: p.market,
				americanOdds: p.americanOdds,
				decimalOdds: americanToDecimal(p.americanOdds),
				label: p.label,
			}));
			placed = [
				{
					betID: nextID++,
					season: g.get("season"),
					placedAt: Date.now(),
					americanOdds: decimalToAmerican(combined),
					decimalOdds: combined,
					stake: totalStake,
					label: parlayName(picks.map(pricedLeg)),
					// Placeholder - a parlay settles via its legs, never this.
					market: picks[0]!.market,
					legs,
					...(links?.some((row) => row.some((r) => r !== 0)) ? { links } : {}),
				},
			];
		} else {
			for (const pick of picks) {
				if (!Number.isFinite(pick.stake) || pick.stake <= 0) {
					throw new Error("Enter a stake.");
				}
			}
			totalStake = picks.reduce((sum, p) => sum + p.stake, 0);
			placed = picks.map((pick) => ({
				betID: nextID++,
				season: g.get("season"),
				placedAt: Date.now(),
				americanOdds: pick.americanOdds,
				decimalOdds: americanToDecimal(pick.americanOdds),
				stake: pick.stake,
				label: pick.label,
				market: pick.market,
			}));
		}

		// (What the page shows it has: money a live game has already paid isn't
		// there yet, or betting it would say how the game ends.)
		const gate = await getLiveGate();
		if (totalStake > walletShown(sb, gate, g.get("season")).balance) {
			throw new Error("Not enough $ for that stake.");
		}

		sb.balance -= totalStake;
		sb.bets.push(...placed);
		await idb.cache.teams.put(t);
		// Money just moved - don't leave it sitting in the cache's 4-second
		// auto-flush window where a reload would silently lose it.
		try {
			await idb.cache.flush();
		} catch {}
		const { balance, bets } = walletShown(sb, gate, g.get("season"));
		return { balance, bets };
	});

// Place a single bet. Thin wrapper around placeBetSlip for a one-pick slip.
export const placeBet = async (pick: { tid: number } & BetPick) =>
	placeBetSlip({ tid: pick.tid, picks: [pick] });

// The number of playoff rounds this league runs, so a champion = a team that
// won them all.
const numPlayoffRounds = () => g.get("numGamesPlayoffSeries").length;

// Has season X's regular season finished (final win totals + division winners
// are known)?
const regularSeasonDone = (season: number) =>
	g.get("season") > season ||
	(g.get("season") === season && g.get("phase") >= PHASE.PLAYOFFS);

// Have season X's playoffs finished (champion + conference winners known)?
const playoffsDone = (season: number) =>
	g.get("season") > season ||
	(g.get("season") === season && g.get("phase") > PHASE.PLAYOFFS);

// Resolve a single bet against current league state. Returns the outcome, or
// undefined if it can't be settled yet (game not played, season not over, …).
// The played game a market is about, or whether it is still to be played.
//
// By gid first. When that misses, by matchup: the playoff schedule is rebuilt
// every day (setSchedule clears and re-adds), and a row can come back under a
// new gid - a bet keyed to the old one would otherwise sit open, or be voided,
// for a game that was played and is sitting in the box scores. The matchup
// and day were recorded when the bet was placed; a bet from before that
// carries the matchup in its label ("BAL +3.5 — BAL @ ATL"), and among
// repeat matchups (a playoff series) the first game at or after the bet's
// own gid is the one it was placed on.
const findGameForMarket = async (
	m: SportsbookGameRef,
	season: number,
	label?: string,
): Promise<{ game?: any; stillScheduled: boolean }> => {
	const byGid = await idb.merged.games.get(m.gid);
	if (byGid?.won && byGid.lost) {
		return { game: byGid, stillScheduled: false };
	}
	// A college game keeps its gid from schedule to box score (the pro
	// matchup search below reads only pro rows).
	if (isCollegeGid(m.gid)) {
		return {
			game: undefined,
			stillScheduled: !!byGid || !!(await idb.cache.schedule.get(m.gid)),
		};
	}
	let homeTid = m.homeTid;
	let awayTid = m.awayTid;
	if (homeTid === undefined || awayTid === undefined) {
		const parsed = /— (\S+) @ (\S+)$/.exec(label ?? "");
		if (parsed) {
			const teams = await idb.cache.teams.getAll();
			awayTid = teams.find((t) => t.abbrev === parsed[1])?.tid;
			homeTid = teams.find((t) => t.abbrev === parsed[2])?.tid;
		}
	}
	if (homeTid !== undefined && awayTid !== undefined) {
		// The cache carries the season's games; the disk scan is only for a
		// box score that has already been evicted from it.
		let games = (await idb.cache.games.getAll()).filter(
			(gm) => gm.season === season,
		);
		if (games.length === 0) {
			try {
				games = await idb.merged.games.getAll({ season });
			} catch {
				games = [];
			}
		}
		const played = games
			.filter(
				(gm) =>
					gm.won &&
					gm.lost &&
					gm.teams[0]?.tid === homeTid &&
					gm.teams[1]?.tid === awayTid,
			)
			.sort((a, b) => a.gid - b.gid);
		const match =
			(m.day !== undefined
				? played.find((gm) => gm.day === m.day)
				: undefined) ?? played.find((gm) => gm.gid >= m.gid);
		if (match) {
			return { game: match, stillScheduled: false };
		}
		if (byGid) {
			// The row is there but has no result yet.
			return { game: undefined, stillScheduled: true };
		}
		const scheduled = (await idb.cache.schedule.getAll()).some(
			(row) =>
				row.gid === m.gid ||
				(row.homeTid === homeTid && row.awayTid === awayTid),
		);
		return { game: undefined, stillScheduled: scheduled };
	}
	const stillScheduled = await idb.cache.schedule.get(m.gid);
	return { game: undefined, stillScheduled: !!stillScheduled };
};

// "void" means the market can no longer be resolved at all (its data is
// gone, or ambiguous) - the stake is refunded, same as a push, but it's kept
// as a distinct result so bet history is honest about why.
const resolveMarket = async (
	m: SportsbookMarket,
	// The bet's own season and label, for grading a game market whose gid no
	// longer finds its game.
	context: {
		season: number;
		label?: string;
		localOnly?: boolean;
		// A school's bet: the college season's results (collegeBets.ts).
		college?: boolean;
	},
): Promise<"won" | "lost" | "push" | "void" | undefined> => {
	if (
		m.type === "gameMoneyline" ||
		m.type === "gameSpread" ||
		m.type === "gameTotal"
	) {
		const { game, stillScheduled } = await findGameForMarket(
			m,
			context.season,
			context.label,
		);
		if (!game) {
			// Distinguish "hasn't been played yet" from "was played, but its box
			// score is gone" (deleteOldBoxScores at season rollover, or a
			// user-triggered Delete Old Data can prune the `games` store before
			// settlement runs). A bet whose game record vanished can never resolve
			// a true outcome from data alone - void it (refund) rather than hang
			// forever with the stake frozen, or guess at a result.
			if (stillScheduled) {
				return undefined; // genuinely hasn't been played yet
			}
			// A device that is not in charge of simming only grades from box
			// scores it has; whether the game is gone for good is the simmer's
			// call.
			return context.localOnly ? undefined : "void";
		}
		const home = game.teams[0];
		const away = game.teams[1];
		if (m.type === "gameMoneyline") {
			// A tie (no shootout, overtimes run out) is a push either way - the
			// game records its "winner" as the away side then, which paid one
			// moneyline and lost the other.
			if (
				typeof game.won.pts === "number" &&
				game.won.pts === game.lost.pts &&
				(game.won.sPts ?? 0) === (game.lost.sPts ?? 0)
			) {
				return "push";
			}
			return game.won.tid === m.pickTid ? "won" : "lost";
		}
		if (m.type === "gameTotal") {
			const total = home.pts + away.pts;
			if (total === m.line) {
				return "push";
			}
			return total > m.line === (m.side === "over") ? "won" : "lost";
		}
		// gameSpread: pick covers if its margin + line > 0.
		const pick = home.tid === m.pickTid ? home : away;
		const opp = home.tid === m.pickTid ? away : home;
		const adj = pick.pts - opp.pts + m.line;
		if (adj === 0) {
			return "push";
		}
		return adj > 0 ? "won" : "lost";
	}

	// Everything below reads season state that a device not in charge of
	// simming may hold stale; those markets wait for the simmer.
	if (context.localOnly) {
		return undefined;
	}

	if (m.type === "series") {
		return gradeSeries(m);
	}

	if (
		context.college &&
		m.type !== "playerProp" &&
		m.type !== "playerMilestone" &&
		m.type !== "teamGameProp" &&
		m.type !== "gameProp"
	) {
		return resolveCollegeMarket(m, context.season);
	}

	if (m.type === "winTotal") {
		if (!regularSeasonDone(m.season)) {
			return undefined;
		}
		const teamSeasons = await team.getFormattedAll({
			attrs: ["tid"],
			seasonAttrs: ["won"],
			season: m.season,
		});
		const ts = teamSeasons.find((t) => t.tid === m.pickTid);
		if (!ts) {
			// Team no longer exists (contracted) - can't be resolved either way.
			return "void";
		}
		const wins = ts.seasonAttrs.won;
		if (wins === m.line) {
			return "push";
		}
		return wins > m.line === (m.side === "over") ? "won" : "lost";
	}

	if (m.type === "div") {
		if (!regularSeasonDone(m.season)) {
			return undefined;
		}
		const teamSeasons = (await team.getFormattedAll({
			attrs: ["tid"],
			seasonAttrs: [
				"won",
				"lost",
				"tied",
				"otl",
				"winp",
				"pts",
				"cid",
				"did",
				"wonDiv",
				"lostDiv",
				"tiedDiv",
				"otlDiv",
				"wonConf",
				"lostConf",
				"tiedConf",
				"otlConf",
			],
			season: m.season,
			showNoStats: true,
		})) as any[];
		const inDiv = teamSeasons.filter((t) => t.seasonAttrs.did === m.did);
		if (inDiv.length === 0) {
			// The division has no teams left in it (e.g. all contracted, or
			// realigned away) - there's no winner to compare against.
			return "void";
		}
		// The division's champion as the standings have it - tiebreakers and
		// all - not whichever of two co-leaders came first in the list.
		const [winner] = await orderTeams(inDiv, teamSeasons, {
			season: m.season,
		});
		return winner?.tid === m.pickTid ? "won" : "lost";
	}

	if (m.type === "champion" || m.type === "conf") {
		if (!playoffsDone(m.season)) {
			return undefined;
		}
		const rounds = numPlayoffRounds();
		const teamSeasons = await team.getFormattedAll({
			attrs: ["tid", "cid"],
			seasonAttrs: ["playoffRoundsWon"],
			season: m.season,
		});
		if (m.type === "champion") {
			const champ = teamSeasons.find(
				(t) => t.seasonAttrs.playoffRoundsWon === rounds,
			);
			// No team completed every round (e.g. the playoff format changed
			// mid-season) - the outcome the bet was on was never actually decided.
			if (!champ) {
				return "void";
			}
			return champ.tid === m.pickTid ? "won" : "lost";
		}
		// Conference winner = a team from that conference that reached the
		// finals (won every round but possibly the last). With the playoffs
		// not split by conference both finalists can come from one, or none
		// from another: a pick wins if it got there, and loses if it did not -
		// never voided while the finals were played.
		const finalists = teamSeasons.filter(
			(t) => t.seasonAttrs.playoffRoundsWon >= rounds - 1,
		);
		if (finalists.length === 0) {
			return "void";
		}
		return finalists.some((t) => t.tid === m.pickTid && t.cid === m.cid)
			? "won"
			: "lost";
	}

	if (m.type === "award") {
		const awards = await idb.merged.awards.get(m.season);
		if (!awards) {
			return undefined; // not decided yet
		}
		const winner = legacyAwardPids(awards).individual[m.award];
		// Some awards (e.g. MIP in year 1) can be absent - then any bet loses once
		// the awards exist.
		if (!winner) {
			return "lost";
		}
		return winner.pid === m.pid ? "won" : "lost";
	}

	if (m.type === "allStarTeam") {
		const allStars = await idb.merged.allStars.get(m.season);
		if (!allStars) {
			// Not selected yet - or never will be: a season over with no All-Star
			// game picked no roster, and a bet on it is refunded.
			return regularSeasonDone(m.season) ? "void" : undefined;
		}
		const madeIt = [
			...allStars.teams[0],
			...allStars.teams[1],
			...allStars.remaining,
		].some((p) => p.pid === m.pid);
		return madeIt ? "won" : "lost";
	}

	if (m.type === "allLeagueTeam" || m.type === "allDefensiveTeam") {
		const awards = await idb.merged.awards.get(m.season);
		if (!awards) {
			return undefined; // not decided yet
		}
		const legacy = legacyAwardPids(awards);
		const teams =
			m.type === "allLeagueTeam" ? legacy.allLeague : legacy.allDefensive;
		// This award category doesn't exist for this sport/season - can't resolve.
		if (teams.length === 0) {
			return "void";
		}
		const players = teams[m.tier - 1] ?? [];
		return players.some((p) => p.pid === m.pid) ? "won" : "lost";
	}

	if (m.type === "allRookieTeam") {
		const awards = await idb.merged.awards.get(m.season);
		if (!awards) {
			return undefined; // not decided yet
		}
		const players = legacyAwardPids(awards).allRookie;
		// No All-Rookie team in this league - refunded, as All-League and
		// All-Defensive are.
		if (players.length === 0) {
			return "void";
		}
		return players.some((p) => p.pid === m.pid) ? "won" : "lost";
	}

	if (
		m.type === "playerProp" ||
		m.type === "playerMilestone" ||
		m.type === "teamGameProp" ||
		m.type === "gameProp"
	) {
		const { game, stillScheduled } = await findGameForMarket(m, context.season);
		if (!game) {
			// Same "genuinely not played yet" vs "data is gone" distinction as the
			// top-level game markets above.
			return stillScheduled || context.localOnly ? undefined : "void";
		}

		if (m.type === "gameProp") {
			// Only "overtime" exists today.
			return (game.overtimes ?? 0) > 0 ? "won" : "lost";
		}

		// Teams (and players, below) don't carry a derived "trb" in the raw box
		// score - it's always orb+drb, same as the projection side in
		// getGameProps.ts.
		const statOf = (row: any, stat: string): number =>
			stat === "trb" ? (row.orb ?? 0) + (row.drb ?? 0) : (row[stat] ?? 0);

		if (m.type === "teamGameProp") {
			const team = game.teams.find((t: any) => t.tid === m.tid);
			if (!team) {
				return "void"; // team no longer exists (contracted)
			}
			const value = statOf(team, m.stat);
			if (value === m.line) {
				return "push";
			}
			return value > m.line === (m.side === "over") ? "won" : "lost";
		}

		// playerProp / playerMilestone: find this player's box-score row across
		// both teams' rosters for the game.
		const player = [...game.teams[0].players, ...game.teams[1].players].find(
			(p: any) => p.pid === m.pid,
		);
		// Didn't play (DNP, inactive, traded away before the game) - there's no
		// real outcome to grade, so refund rather than guess or auto-lose.
		if (!player || !(player.min > 0)) {
			return "void";
		}

		if (m.type === "playerMilestone") {
			const hit = m.milestone === "dd" ? player.dd : player.td;
			return hit ? "won" : "lost";
		}

		// playerProp - combo stats sum their components' real box-score values.
		let value: number;
		if (m.stat === "pra") {
			value =
				statOf(player, "pts") + statOf(player, "trb") + statOf(player, "ast");
		} else if (m.stat === "pr") {
			value = statOf(player, "pts") + statOf(player, "trb");
		} else if (m.stat === "pa") {
			value = statOf(player, "pts") + statOf(player, "ast");
		} else {
			value = statOf(player, m.stat);
		}
		if (value === m.line) {
			return "push";
		}
		return value > m.line === (m.side === "over") ? "won" : "lost";
	}

	return undefined;
};

type BetResolution = {
	// undefined = can't settle yet (a leg's game hasn't been played).
	result: "won" | "lost" | "push" | "void" | undefined;
	// For a parlay, the effective decimal multiplier after dropping pushed/voided
	// legs; undefined for a straight bet (use bet.decimalOdds).
	payoutDecimal?: number;
	// Per-leg outcomes, for a parlay (so history/UI can show which leg missed).
	legs?: SportsbookBetLeg[];
	// A series bet's, with the game that decided it on it.
	market?: SportsbookMarket;
};

const decidedMarket = async (
	market: SportsbookMarket,
	result: BetResolution["result"],
) =>
	market.type === "series" && (result === "won" || result === "lost")
		? withDecidingGame(market)
		: market;

// Resolve a whole ticket. A straight bet resolves its one market. A parlay
// resolves every leg: it stays open until all legs are decided, then loses if
// ANY leg lost; otherwise pushed/voided legs drop out and what's left pays what
// it would have as a parlay of its own when the bet was placed (a real book's
// rule, same game parlays too). If every leg pushed/voided, the whole ticket is
// refunded.
const resolveBet = async (
	bet: SportsbookBet,
	localOnly = false,
	college = false,
): Promise<BetResolution> => {
	const context = { season: bet.season, label: bet.label, localOnly, college };
	if (!bet.legs || bet.legs.length === 0) {
		const result = await resolveMarket(bet.market, context);
		return { result, market: await decidedMarket(bet.market, result) };
	}

	const legResults: Awaited<ReturnType<typeof resolveMarket>>[] = [];
	for (const leg of bet.legs) {
		legResults.push(
			await resolveMarket(leg.market, { ...context, label: leg.label }),
		);
	}
	// A leg lost is the ticket lost, there and then - not left open till the
	// rest are decided (where it could still be cancelled).
	const lost = legResults.includes("lost");
	if (!lost && legResults.includes(undefined)) {
		return { result: undefined };
	}
	const legs: SportsbookBetLeg[] = [];
	for (const [i, leg] of bet.legs.entries()) {
		const result = legResults[i];
		legs.push({
			...leg,
			market: await decidedMarket(leg.market, result),
			result,
		});
	}
	if (lost) {
		return { result: "lost", legs };
	}
	const survivors = legs.flatMap((leg, i) => (leg.result === "won" ? [i] : []));
	if (survivors.length === 0) {
		return { result: "push", payoutDecimal: 1, legs };
	}
	const payoutDecimal =
		survivors.length === legs.length
			? bet.decimalOdds
			: parlayDecimalOdds(
					survivors.map((i) => pricedLeg(legs[i]!)),
					linksOf(bet.links, survivors),
				);
	return { result: "won", payoutDecimal, legs };
};

// The games a bet is on.
const gidsOf = (bet: SportsbookBet) =>
	[bet.market, ...(bet.legs ?? []).map((leg) => leg.market)]
		.map(marketGid)
		.filter((gid) => gid !== undefined);

// "Sportsbook: 3 bets settled (1 won), -$2,000."
const settledText = (bets: readonly SportsbookBet[]) => {
	const count = (result: SportsbookBet["result"]) =>
		bets.filter((bet) => bet.result === result).length;
	// (Money back is neither won nor lost.)
	let net = 0;
	for (const { result, stake, decimalOdds } of bets) {
		if (result === "won") {
			net += stake * (decimalOdds - 1);
		} else if (result === "lost") {
			net -= stake;
		}
	}
	const voided = count("void");
	return `Sportsbook: ${bets.length} bet${bets.length === 1 ? "" : "s"} settled (${count("won")} won${
		voided > 0 ? `, ${voided} voided (refunded)` : ""
	}), ${net >= 0 ? "+" : ""}${formatSportsbookMoney(net)}.`;
};

// Settle every open bet whose outcome is now known, crediting winnings to the
// team wallet and moving the bet to history. Idempotent - safe to call after
// each day's games and on every phase change; unresolved bets are left open.
// Runs on whoever is simming; wallet changes sync to the room via the team
// record. Returns true if anything settled.
export const settleBets = async (
	conditions?: Conditions,
	// localOnly: this device is not in charge of simming. It settles only its
	// own teams' game bets, from box scores it already has, and leaves the
	// futures to the simmer. Without this a bet placed here sat open for as
	// long as the simmer never learned of it.
	{ localOnly = false }: { localOnly?: boolean } = {},
) =>
	withSportsbookLock(async () => {
		// Pro teams, and the schools with bets open (their wallets bet on
		// the college book).
		const teams = [
			...(await idb.cache.teams.getAll()),
			...(g.get("collegeLevel")
				? (await idb.cache.teams.getAllSchools()).filter(
						(t) => (t.sportsbook?.bets?.length ?? 0) > 0,
					)
				: []),
		];
		const userTids = new Set([...g.get("userTids"), ...collegeUserTids()]);
		let anySettled = false;

		for (const { tid, sportsbook } of teams) {
			if (!sportsbook?.bets || sportsbook.bets.length === 0) {
				continue;
			}
			if (localOnly && !userTids.has(tid)) {
				continue;
			}

			const graded: SportsbookBet[] = [];
			for (const bet of sportsbook.bets) {
				// One bet that cannot be graded must not freeze the whole wallet -
				// it stays open, and the rest settle.
				let resolution: BetResolution;
				try {
					resolution = await resolveBet(bet, localOnly, isSchoolTid(tid));
				} catch (error) {
					console.error(`Sportsbook: could not grade bet ${bet.betID}`, error);
					continue;
				}
				const { result, payoutDecimal, legs, market } = resolution;
				if (result === undefined) {
					continue;
				}
				// A reduced parlay pays a smaller multiplier than the ticket's
				// original combined odds; store the effective one so the paid-out
				// amount shown in history matches what was actually credited.
				const effectiveDecimal = payoutDecimal ?? bet.decimalOdds;
				const done = {
					...bet,
					...(legs ? { legs } : {}),
					...(market ? { market } : {}),
					decimalOdds: result === "won" ? effectiveDecimal : bet.decimalOdds,
					result,
					settledAt: Date.now(),
				};
				graded.push(done);
			}

			if (graded.length === 0) {
				continue;
			}

			// The wallet as it is now: a bet of his can have come in from another
			// device while these were graded, or one of them settled there.
			const t = (await idb.cache.teams.get(tid))!;
			const sb = ensureWallet(t);
			const open = new Set(sb.bets.map(({ betID }: SportsbookBet) => betID));
			const settled = graded.filter(({ betID }) => open.has(betID));
			if (settled.length === 0) {
				continue;
			}
			const over = new Set(settled.map(({ betID }) => betID));
			anySettled = true;
			t.sportsbook = {
				balance: settled.reduce((sum, bet) => sum + paid(bet), sb.balance),
				bets: sb.bets.filter(({ betID }: SportsbookBet) => !over.has(betID)),
				history: [...settled.reverse(), ...sb.history].slice(
					0,
					SPORTSBOOK_HISTORY_LIMIT,
				),
			};
			await idb.cache.teams.put(t);

			// Let the managing user know how their slips landed - the ones on a
			// game still being played live, once it's over on the screen.
			if (userTids.has(tid)) {
				const { hidden } = await getLiveGate();
				for (const [live, bets] of Map.groupBy(settled, (bet) =>
					gidsOf(bet)
						.filter((gid) => hidden.has(gid))
						.sort((a, b) => a - b)
						.join(","),
				)) {
					logEvent(
						{
							type: "info",
							text: settledText(bets),
							gids:
								live === ""
									? [...new Set(bets.flatMap(gidsOf))]
									: live.split(",").map(Number),
							saveToDb: false,
							// (A school's pops up on the College side only.)
							...(isSchoolTid(tid) ? { level: "college" as const } : {}),
						},
						conditions,
					);
				}
			}
		}

		if (anySettled) {
			// Payouts are money too - flush them, but not mid-sim/phase-change
			// (flushing then is unsafe/wasteful; those paths flush when they end).
			if (!sim.isActive() && !lock.get("newPhase") && !local.autoPlayUntil) {
				try {
					await idb.cache.flush();
				} catch {}
			}
			void toUI("realtimeUpdate", [["watchList"]]);
		}
		return anySettled;
	});

// Settle bets only if this device is allowed to write shared state right now
// (single player, or the sim authority in a synced room). Used by the
// Sportsbook page's catch-up settle - a NON-authority device settling from its
// own (possibly slightly stale) local cache would risk computing a wrong
// result AND would race the authority device as a second writer to the same
// team records. A skipped settle here is harmless: the authority device (or
// the next phase change / sim) will settle it instead.
export const settleBetsIfAuthority = async (conditions?: Conditions) => {
	const engine = getSyncEngine();
	if (engine !== undefined && !engine.isAuthority()) {
		// Not in charge of simming: settle only what the box scores here
		// already decide (this device's own game bets). The simmer keeps the
		// futures, and a wallet it also settles lands on the same numbers.
		return settleBets(conditions, { localOnly: true });
	}
	return settleBets(conditions);
};
