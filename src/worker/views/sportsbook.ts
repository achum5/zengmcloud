import { g, logEvent } from "../util/index.ts";
import { idb } from "../db/index.ts";
import type { SportsbookBet } from "../../common/types.ts";
import { defineView, keepType, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	allRookieSpots,
	getLines,
	type SportsbookBoard,
} from "../core/sportsbook/getLines.ts";
import {
	collegeBettorTid,
	collegeUserTids,
	getCollegeLines,
} from "../core/sportsbook/collegeLines.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { walletBeforeLiveGames } from "../core/sportsbook/liveHold.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import {
	marketGid,
	SPORTSBOOK_PRESEASON_GRANT,
	SPORTSBOOK_TABS,
	type SportsbookTab,
} from "../../common/sportsbook.ts";

const processInputs = (params: RouteParams<"sportsbook">) => ({
	// Each tab is its own URL, so the back button and a reload land where you
	// left off instead of resetting to Games.
	tab: SPORTSBOOK_TABS.includes(params.tab as any)
		? (params.tab as SportsbookTab)
		: "games",
	// The college book (collegeLines.ts), on the College side.
	college: params.level === "college" && !!g.get("collegeLevel"),
});

// The priced board is reused across tab switches (see below).
const keepPrevOutput = {
	board: keepType<SportsbookBoard | undefined>(),
};

const updateSportsbook = async ({
	inputs,
	updateEvents,
	prevInputs,
	prevOutput,
}: ViewArgs<typeof processInputs, typeof keepPrevOutput>) => {
	// Anything that can actually move a line or a balance.
	const dataChanged =
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("newPhase") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("gameAttributes") ||
		// Bets placed/settled bump this so the wallet + open bets refresh.
		updateEvents.has("watchList") ||
		// A game shown live started or finished (see core/sportsbook/liveHold.ts).
		updateEvents.has("liveGames");

	// Switching tabs changes only the URL, so without this the view returns
	// undefined, the UI keeps the props it already had, and the page stays on
	// whatever tab it first rendered.
	const tabChanged =
		inputs.tab !== prevInputs?.tab || inputs.college !== prevInputs?.college;
	const { college } = inputs;

	if (dataChanged || tabChanged) {
		// Catch-up settlement (a bet whose outcome is already known but that a
		// missed hook didn't settle) is NOT done here. This function runs as a
		// view load, which is deliberately never cloud-tracked for sync (see
		// SKIP_CHANGESET_CAPTURE in worker/index.ts) - settling here would apply
		// the payout to this device's local cache only, and the NEXT time this
		// device reconciles with the room's canonical state, that change would be
		// silently reverted ("money resets"). The UI instead fires the real
		// captured `main.sportsbookSettle` call when this page loads, which goes
		// through the normal mutation pipeline and actually publishes to the room.
		//
		// The board must never take down the page - if the odds engine fails for
		// any reason, render an empty book (wallet + bets still work).
		// Pricing the whole book is expensive - a 4000-iteration futures Monte
		// Carlo, a playoff bracket sim, the award boards, and every player in the
		// league through player.formatAll. None of it can change just because you
		// clicked a different tab, and recomputing it on every tab click is what
		// made this page feel slow. Reuse the board unless something actually
		// moved.
		let board: SportsbookBoard | undefined =
			dataChanged || inputs.college !== prevInputs?.college
				? undefined
				: prevOutput.board;
		try {
			board ??= college ? await getCollegeLines() : await getLines();
		} catch (error) {
			console.error("Sportsbook board failed to compute", error);
			logEvent({
				type: "error",
				text: `Sportsbook lines unavailable: ${
					error instanceof Error ? error.message : String(error)
				}`,
				saveToDb: false,
			});
			board = {
				games: [],
				championship: [],
				conferences: [],
				divisions: [],
				winTotals: [],
				awards: [],
				allLeague: [],
				allDefensive: [],
				allRookie: [],
				allStar: [],
				allStarRosterSize: g.get("allStarNum") * 2,
				allRookieSpots: allRookieSpots(),
				liveHold: false,
				college,
				finalFour: [],
				names: undefined,
				teamInfo: undefined,
				confNames: undefined,
			};
		}

		// The college book's bettor is the school this device coaches (a
		// follower coaching none only sees the lines: -1).
		const userTid = college ? (collegeBettorTid() ?? -1) : g.get("userTid");
		const teams = college
			? await idb.cache.teams.getAllSchools()
			: await idb.cache.teams.getAll();

		// Bets graded on a game still being played out live are shown open, and
		// their payouts not in the balances yet.
		// (And the futures a live game's tip-off settled by ending the season.)
		const { hidden, phase: heldPhase } = await getLiveGate();
		const held =
			heldPhase === undefined
				? undefined
				: { phase: heldPhase, season: g.get("season") };
		const sbOf = (t: (typeof teams)[number] | undefined) => {
			const sb = t?.sportsbook;
			return walletBeforeLiveGames(
				{
					balance: sb?.balance ?? SPORTSBOOK_PRESEASON_GRANT,
					bets: sb?.bets ?? [],
					history: sb?.history ?? [],
				},
				hidden,
				held,
			);
		};

		// The device's own team is the one that bets. A team with no wallet yet
		// (e.g. a league imported mid-season, before its first preseason grant) is
		// shown holding the standard grant; it's persisted the first time a bet is
		// placed.
		const sb = sbOf(teams.find((team) => team.tid === userTid));
		const wallet = {
			canBet: userTid >= 0,
			tid: userTid,
			balance: sb.balance,
			bets: sb.bets,
			history: sb.history.slice(0, 40),
		};

		// The human-managed teams' balances, just for fun (a little leaderboard).
		const userTids = college ? collegeUserTids() : new Set(g.get("userTids"));
		const userWallets = teams
			.filter((t) => userTids.has(t.tid))
			.map((t) => ({ tid: t.tid, sb: sbOf(t) }));
		const balances = userWallets
			.map(({ tid, sb }) => ({ tid, balance: sb.balance }))
			.sort((a, b) => b.balance - a.balance);

		// Every user team's slips, so league-mates can sweat each other's bets.
		// Bets live on the (synced) team record, so this is just a read.
		const leagueBets = userWallets
			.map(({ tid, sb }) => ({
				tid,
				balance: sb.balance,
				open: sb.bets,
				settled: sb.history.slice(0, 10),
			}))
			.sort((a, b) => b.balance - a.balance);

		// Every game any bet references (a straight game bet, or any leg of a
		// parlay), resolved to what a box-score link needs: the game's season and
		// a team anchor. Only games that have actually been played (so a box score
		// exists) get an entry, so open bets on unplayed games simply don't link.
		const gidsReferenced = new Set<number>();
		const collectGids = (bet: SportsbookBet) => {
			const one = marketGid(bet.market);
			if (one !== undefined) {
				gidsReferenced.add(one);
			}
			for (const leg of bet.legs ?? []) {
				const g2 = marketGid(leg.market);
				if (g2 !== undefined) {
					gidsReferenced.add(g2);
				}
			}
		};
		for (const bet of wallet.bets) {
			collectGids(bet);
		}
		for (const bet of wallet.history) {
			collectGids(bet);
		}
		for (const teamBets of leagueBets) {
			for (const bet of [...teamBets.open, ...teamBets.settled]) {
				collectGids(bet);
			}
		}

		const teamInfoCache = g.get("teamInfoCache");
		const schoolInfoCache = g.get("schoolInfoCache") ?? [];
		const abbrevOf = (tid: number) =>
			isSchoolTid(tid)
				? (schoolInfoCache[sidOfTid(tid)]?.abbrev ?? "")
				: (teamInfoCache[tid]?.abbrev ?? "");
		const gameLinks: Record<number, { abbrevTid: string; season: number }> = {};
		for (const gid of gidsReferenced) {
			if (hidden.has(gid)) {
				continue; // its box score would give the final away
			}
			const game = await idb.merged.games.get(gid);
			if (!game || !game.won || !game.lost) {
				continue; // not played yet, or box score pruned - nothing to link to
			}
			const tid = game.teams[0].tid;
			const abbrev = abbrevOf(tid);
			gameLinks[gid] = {
				abbrevTid: `${abbrev}_${tid}`,
				season: game.season,
			};
		}

		return {
			board,
			wallet,
			balances,
			leagueBets,
			gameLinks,
			userTid,
			phase: heldPhase ?? g.get("phase"),
			season: g.get("season"),
			// Which tab the URL asked for - each one is its own route.
			tab: inputs.tab ?? "games",
			college,
		};
	}
};

export default defineView({
	id: "sportsbook",
	processInputs,
	keepPrevOutput,
	load: updateSportsbook,
});
