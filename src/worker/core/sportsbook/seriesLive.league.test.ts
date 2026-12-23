import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { sameSeries, type SeriesPick } from "../../../common/seriesBets.ts";
import type { SportsbookMarket } from "../../../common/types.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { readPages } from "../../../test/livePages.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { setLiveClockProvider } from "../../util/liveSpoilers.ts";
import { game, phase, season } from "../index.ts";
import setGameAttributes from "../league/setGameAttributes.ts";
import { placeBetSlip } from "./bets.ts";

// A WHOLE PLAYOFFS OF SERIES BETS, every night of it with games still being
// played live: what was bet on them, and what the book has on the other
// series, never says how one of them is going.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(5);
	(idb as any).league = undefined;
	await createArenaLeague(9412);
	await setGameAttributes({
		aiTradesFactor: 0,
		numGamesPlayoffSeries: [3, 3],
		numPlayoffByes: 0,
		playIn: false,
	});
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await game.play(8, conditions);
	await phase.newPhase(PHASE.PLAYOFFS, conditions);
	await idb.cache.flush();
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	setLiveClockProvider(undefined);
});

const page = async (): Promise<any> =>
	(await readPages({ book: { id: "sportsbook", params: {} } })).book;

test("every night of the playoffs", async () => {
	const tid = g.get("userTid");
	const placed: Record<string, number> = {};
	let nights = 0;
	let heldBack = 0;
	while (g.get("phase") === PHASE.PLAYOFFS && nights < 40) {
		nights += 1;
		// One of everything that's on the board.
		const { board } = await page();
		const picks = board.series.flatMap(
			({ exact, games, home, away, nextGid, spread, tids, winner }: any) => {
				const bet = (americanOdds: number, pick: SeriesPick) => {
					placed[pick.on] = (placed[pick.on] ?? 0) + 1;
					return {
						stake: 1,
						americanOdds,
						label: `${pick.on} — ${home.abbrev} vs ${away.abbrev} series`,
						market: {
							type: "series",
							season: g.get("season"),
							tids,
							pick,
							...(nextGid === undefined ? {} : { nextGid }),
						} satisfies SportsbookMarket,
					};
				};
				return [
					...(winner
						? [bet(winner.away, { on: "winner", tid: away.tid })]
						: []),
					...(spread
						? [
								bet(spread.home, {
									on: "spread",
									tid: home.tid,
									line: spread.line,
								}),
							]
						: []),
					...(games
						? [bet(games.over, { on: "games", side: "over", line: games.line })]
						: []),
					...exact.map((row: any) =>
						bet(row.americanOdds, {
							on: "exact",
							tid: row.tid,
							games: row.games,
						}),
					),
				];
			},
		);
		if (picks.length > 0) {
			await placeBetSlip({ tid, picks });
		}
		const before = await page();

		const today = await season.getSchedule(true);
		const gids = today.map(({ gid }) => gid);
		setLiveClockProvider(() => new Set(gids));
		await game.play(1, conditions);

		// All of them on: the wallet as it was, and no series up that's playing.
		const all = await page();
		for (const key of ["balance", "bets", "history"]) {
			assert.deepEqual(all.wallet[key], before.wallet[key]);
		}
		assert.isTrue(all.board.seriesHeld);
		for (const { tids } of all.board.series) {
			assert.isFalse(
				today.some((row) => sameSeries([row.homeTid, row.awayTid], tids)),
			);
		}

		// Only the last one on: nothing on the page that depends on it. What
		// was bet on it is open, and nothing open says it's decided.
		const last = today.at(-1)!;
		const live: [number, number] = [last.homeTid, last.awayTid];
		setLiveClockProvider(() => new Set([last.gid]));
		const one = await page();
		const openOnIt = (wallet: any) =>
			wallet.bets.filter(({ market }: any) => sameSeries(market.tids, live));
		assert.deepEqual(openOnIt(one.wallet), openOnIt(before.wallet));
		for (const { market } of one.wallet.bets) {
			assert.isUndefined(market.decidedGid);
		}
		for (const { tids } of one.board.series) {
			assert.isFalse(sameSeries(tids, live));
			assert.isTrue(
				before.board.series.some((row: any) => sameSeries(row.tids, tids)) ||
					today.some((row) => sameSeries([row.homeTid, row.awayTid], tids)),
			);
		}
		setLiveClockProvider(undefined);
		const over = await page();
		heldBack += openOnIt(one.wallet).length - openOnIt(over.wallet).length;
	}

	// The title's won: everything has been graded, and by a game.
	const { bets = [], history = [] } = (await idb.cache.teams.get(tid))!
		.sportsbook!;
	assert.strictEqual(g.get("phase"), PHASE.DRAFT_LOTTERY);
	assert.lengthOf(bets, 0);
	assert.isAbove(heldBack, 0);
	for (const on of ["winner", "spread", "games", "exact"]) {
		assert.isAbove(placed[on] ?? 0, 2, on);
	}
	for (const { market, result } of history) {
		assert.include(["won", "lost"], result);
		assert.isDefined(market.type === "series" ? market.decidedGid : undefined);
	}
}, 600_000);
