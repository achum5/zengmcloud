import { PHASE } from "../../../common/constants.ts";
import {
	marketGid,
	SPORTSBOOK_PRESEASON_GRANT,
} from "../../../common/sportsbook.ts";
import { parlayDecimalOdds } from "../../../common/sameGameParlay.ts";
import type {
	Game,
	ScheduleGame,
	SportsbookBet,
} from "../../../common/types.ts";
import type { LiveGate } from "../../util/liveGameGate.ts";

// WHAT THE BOOK HOLDS BACK WHILE A GAME IS LIVE (see util/liveGameGate.ts).
//
// A game being played out on a screen was decided the moment it tipped off,
// and the book knows it: the bets on it are graded and paid, the next game's
// line has its injuries in it, every futures price has its result in it. None
// of that is shown till the game is over on screen. The next game's line comes
// down for the while. The futures and awards stay up, priced as they stood
// going into the live games (scheduleGoingIn, and liveGameShown.ts for the
// records and stats), and only come down when one game can settle them:
// the last week of the regular season, and the playoffs. The wallet is shown
// as it stood at tip-off. On screen only: what was graded and paid stays
// graded and paid.

// A game line the board leaves off while a game is live: the next game of a
// team still playing (its line knows how this one went), or a playoff day the
// app only drew up once a live game was over.
export const offBoardWhileLive = (
	gate: Pick<LiveGate, "hidden" | "dayCutoff" | "games">,
	matchup: { day: number; homeTid: number; awayTid: number },
): boolean => {
	if (gate.hidden.size === 0) {
		return false;
	}
	if (gate.dayCutoff !== undefined && matchup.day > gate.dayCutoff) {
		return true;
	}
	for (const game of gate.games.values()) {
		for (const t of game.teams) {
			if (t.tid === matchup.homeTid || t.tid === matchup.awayTid) {
				return true;
			}
		}
	}
	return false;
};

type Night = Pick<ScheduleGame, "day" | "date">;

const daysBetween = (from: Night, to: Night) =>
	from.date !== undefined && to.date !== undefined
		? (Date.parse(to.date) - Date.parse(from.date)) / 86_400_000
		: to.day - from.day;

const FUTURES_CLOSE_DAYS = 7;

// Whether the futures and awards come off the board for these live games:
// from the regular season's last week on.
export const futuresOffWhileLive = (
	games: readonly Pick<Game, "day" | "date" | "playoffs">[],
	// The regular season games still to play.
	schedule: readonly Night[],
	postseason: boolean,
): boolean => {
	if (games.length === 0) {
		return false;
	}
	if (postseason) {
		return true;
	}
	return games.some((game) => {
		const { day, date } = game;
		return (
			game.playoffs ||
			day === undefined ||
			!schedule.some(
				(row) => daysBetween({ day, date }, row) >= FUTURES_CLOSE_DAYS,
			)
		);
	});
};

// The games still to play as they stood before the live ones: those are to
// play again.
export const scheduleGoingIn = <T extends { gid: number }>(
	schedule: T[],
	live: readonly T[],
): T[] => {
	const gids = new Set(schedule.map((row) => row.gid));
	const back = live
		.filter((row) => !gids.has(row.gid))
		.sort((a, b) => a.gid - b.gid);
	return back.length === 0 ? schedule : [...back, ...schedule];
};

type Wallet = {
	balance: number;
	bets: SportsbookBet[];
	history: SportsbookBet[];
};

const onHiddenGame = (
	market: SportsbookBet["market"],
	hidden: ReadonlySet<number>,
) => {
	const gid = marketGid(market);
	return gid !== undefined && hidden.has(gid);
};

// Futures graded at the end of the regular season (its standings), and at the
// end of the playoffs (the title, the conferences, the awards) - see
// regularSeasonDone/playoffsDone in bets.ts.
const REGULAR_SEASON_FUTURES = new Set(["winTotal", "div"]);
const SEASON_END_FUTURES = new Set([
	"champion",
	"conf",
	"award",
	"allLeagueTeam",
	"allDefensiveTeam",
	"allRookieTeam",
]);

// A futures bet graded at the end the phase shown is held back from (LiveGate's
// phase: a live game's tip-off ended the regular season, or the season).
export type HeldPhase = { phase: number; season: number };
const gradedByHeldEnd = (
	market: SportsbookBet["market"],
	held: HeldPhase | undefined,
) => {
	if (!held || !("season" in market) || market.season !== held.season) {
		return false;
	}
	if (held.phase === PHASE.PLAYOFFS) {
		return SEASON_END_FUTURES.has(market.type);
	}
	return (
		held.phase < PHASE.PLAYOFFS &&
		(REGULAR_SEASON_FUTURES.has(market.type) ||
			SEASON_END_FUTURES.has(market.type))
	);
};

// What a settled bet put back in the wallet (settleBets).
const credited = (bet: SportsbookBet) =>
	bet.result === "won"
		? bet.stake * bet.decimalOdds
		: bet.result === "push" || bet.result === "void"
			? bet.stake
			: 0;

// (A series, without the game that decided it: which game that is says how the
// game ends.)
const undecided = (market: SportsbookBet["market"]) => {
	if (market.type !== "series") {
		return market;
	}
	const { decidedGid: _decidedGid, ...open } = market;
	return open;
};
const reopenLeg = ({
	result: _result,
	...leg
}: NonNullable<SportsbookBet["legs"]>[number]) => ({
	...leg,
	market: undecided(leg.market),
});

// A settled bet as it was while open.
const reopen = (bet: SportsbookBet): SportsbookBet => {
	const { result: _result, settledAt: _settledAt, ...open } = bet;
	if (!bet.legs || bet.legs.length === 0) {
		return { ...open, market: undecided(bet.market) };
	}
	return {
		...open,
		legs: bet.legs.map(reopenLeg),
		// (A parlay that won is stored at what it paid, its pushed legs out.)
		decimalOdds: parlayDecimalOdds(
			bet.legs.map(({ americanOdds, market }) => ({
				americanOdds,
				gid: marketGid(market),
			})),
			bet.links,
		),
	};
};

// The wallet as it stood before the games still being played live: a bet
// graded on one of them back among the open ones, and what it paid back off
// the balance. A parlay already sunk by a leg in a game that is over stays
// lost - only the live game's leg goes back to undecided. And with `held`, the
// futures its tip-off settled by ending the regular season or the season.
export const walletBeforeLiveGames = <W extends Wallet>(
	wallet: W,
	hidden: ReadonlySet<number>,
	held?: HeldPhase,
): W => {
	if (hidden.size === 0) {
		return wallet;
	}
	const onLive = (market: SportsbookBet["market"]) =>
		onHiddenGame(market, hidden) || gradedByHeldEnd(market, held);
	let balance = wallet.balance;
	const reopened: SportsbookBet[] = [];
	const history: SportsbookBet[] = [];
	for (const bet of wallet.history) {
		const legs = bet.legs && bet.legs.length > 0 ? bet.legs : undefined;
		if (!legs) {
			if (onLive(bet.market)) {
				balance -= credited(bet);
				reopened.push(reopen(bet));
			} else {
				history.push(bet);
			}
			continue;
		}
		const live = legs.map((leg) => onLive(leg.market));
		if (!live.includes(true)) {
			history.push(bet);
			continue;
		}
		if (legs.some((leg, i) => !live[i] && leg.result === "lost")) {
			history.push({
				...bet,
				legs: legs.map((leg, i) => (live[i] ? reopenLeg(leg) : leg)),
			});
			continue;
		}
		balance -= credited(bet);
		reopened.push(reopen(bet));
	}
	if (reopened.length === 0) {
		return wallet;
	}
	return {
		...wallet,
		balance,
		bets: [...wallet.bets, ...reopened].sort((a, b) => a.betID - b.betID),
		history,
	};
};

// A team's wallet as it's shown, and as it bets: without what a game still
// being played live paid it, and holding the standard grant if it has none yet
// (kept the first time it bets).
export const walletShown = (
	sb: Partial<Wallet> | undefined,
	gate: Pick<LiveGate, "hidden" | "phase">,
	season: number,
): Wallet =>
	walletBeforeLiveGames(
		{
			balance: sb?.balance ?? SPORTSBOOK_PRESEASON_GRANT,
			bets: sb?.bets ?? [],
			history: sb?.history ?? [],
		},
		gate.hidden,
		// (And without the futures its tip-off settled by ending the season.)
		gate.phase === undefined ? undefined : { phase: gate.phase, season },
	);
