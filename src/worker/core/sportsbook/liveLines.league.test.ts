import { afterAll, assert, beforeAll, test, vi } from "vitest";
import { clockGame, clockGameAt } from "../../../common/clockGame.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { clockReaches, type LeagueClock } from "../../../common/leagueClock.ts";
import { liveBook, liveBox } from "../../../common/liveFacts.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { parlayDecimalOdds } from "../../../common/sameGameParlay.ts";
import { americanToDecimal, marketGid } from "../../../common/sportsbook.ts";
import { roomNow } from "../../../common/roomClock.ts";
import { decodeStints } from "../../../common/stints.ts";
import type {
	Game,
	LiveScore,
	Player,
	SportsbookMarket,
} from "../../../common/types.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { idb } from "../../db/index.ts";
import { liveClockGames } from "../../util/clockGames.ts";
import { g } from "../../util/index.ts";
import { getLiveGate } from "../../util/liveGameGate.ts";
import { getLiveShown } from "../../util/liveGameShown.ts";
import { getClockDay, simTips } from "../game/clockDay.ts";
import { league, phase, season } from "../index.ts";
import { clockGamesShown } from "../sync/clockLive.ts";
import { placeBetSlip, settleBets } from "./bets.ts";
import { checkLiveBet } from "./liveBets.ts";
import { getGameProps, type GamePropsBoard } from "./getGameProps.ts";
import { liveLines, noteLiveSeen } from "./liveGames.ts";
import { walletShown } from "./liveHold.ts";
import { liveBoard } from "./liveProps.ts";
import { setLiveScreen } from "./liveScreen.ts";
import { quoteParlayLinks } from "./parlayLinks.ts";

// THE BOOK ON A NIGHT PLAYED LIVE BY THE LEAGUE'S CLOCK: every game has its
// lines from tip to final, made from what the screen shows and never from how
// it ended (which is in the file from its tip), and a bet on one goes in at a
// price that's up, is graded when it's over and paid in sight only then.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;
const START = 1_800_000_000_000;
const DAY_MS = 20 * 60_000;
const TID = 0;

let gids: number[];
// The row a game's score on the screen comes from, whatever has become of the
// one in the file.
const rows = new Map<number, Game>();
const scoreNow = () =>
	clockGamesShown(liveClockGames(), roomNow(), undefined).map(
		({ gid, score }) => ({ gid, score }),
	);
let onScreen: () => { gid: number; score?: LiveScore; off?: boolean }[] =
	scoreNow;
// (A new look at every game: nothing kept from the last.)
const forget = async () => {
	onScreen = () => [];
	assert.deepEqual(await liveLines(false), []);
	onScreen = scoreNow;
};
const at = (part: number) => {
	const games = liveClockGames();
	const from = Math.max(...games.map(({ tipAt }) => tipAt));
	const to = Math.min(...games.map(({ endsAt }) => endsAt));
	vi.setSystemTime(Math.round((from + part * (to - from)) / 1000) * 1000);
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(43);
	(idb as any).league = undefined;
	vi.useFakeTimers({ toFake: ["Date"], now: START });
	await createArenaLeague(9971);
	await league.setGameAttributes({ nbaCalendar: true });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await league.setGameAttributes({ aiTradesFactor: 0, userTids: [TID] });
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.FREE_AGENT,
	)) {
		await idb.cache.players.delete(p.pid);
	}
	// To a night of games all on together for a while.
	const { play } = (await import("../game/index.ts")).default;
	let today = await season.getSchedule(true);
	const span = () => {
		const tips = today.map(({ tip }) => tip!);
		return Math.max(...tips) - Math.min(...tips);
	};
	let days = 0;
	while (days < 6 || today.length < 3 || span() > 60) {
		await play(1, conditions);
		days += 1;
		today = await season.getSchedule(true);
	}
	const t = (await idb.cache.teams.get(TID))!;
	t.simAtTip = true;
	await idb.cache.teams.put(t);

	// (Plenty hurt, for that to be kept from the book too.)
	await league.setGameAttributes({ injuryRate: g.get("injuryRate") * 10 });
	const day = (await getClockDay())!;
	const clock: LeagueClock = {
		opensAt: START,
		closesAt: START + DAY_MS,
		fromEt: day.fromEt,
	};
	const through = Math.max(...day.tips);
	vi.setSystemTime(Math.ceil(clockReaches(clock, through)));
	await simTips({ key: day.key, through, clock }, conditions);
	gids = liveClockGames().map(({ gid }) => gid);
	assert.isAtLeast(gids.length, 3);
	for (const gid of gids) {
		rows.set(gid, structuredClone((await idb.cache.games.get(gid))!));
	}
	setLiveScreen({
		games: () => onScreen(),
		book: (gid) => {
			const row = rows.get(gid);
			return row && liveBook(row);
		},
	});
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	vi.useRealTimers();
	setLiveScreen({ games: () => [], book: () => undefined });
});

const everything = async () => ({
	lines: await liveLines(false),
	boards: await Promise.all(gids.slice(0, 2).map((gid) => liveBoard(gid))),
});

// A game's row had it gone another way from here: what's to come of it not
// there, the other side the winner, nobody hurt who isn't off already.
const otherwise = (row: Game): Game => {
	const game = clockGame(row as any)!;
	const { period, played } = clockGameAt(game, roomNow());
	const { scoring, scorers, boxLog, stints } = row as any;
	const scores = scoring.filter(
		(_: number, i: number) => i % 3 === 0 && scoring[i] <= played,
	).length;
	const spans = decodeStints(stints);
	const gone = new Set(
		spans
			.filter(({ spans: on }) => on.at(-1)![1] <= played)
			.map(({ pid }) => pid),
	);
	const [a, b] = [row.won, row.lost];
	return {
		...structuredClone(row),
		won: { ...b, pts: 1 },
		lost: { ...a, pts: 0 },
		scoring: scoring.slice(0, scores * 3),
		scorers: scorers?.slice(0, scores),
		boxLog: boxLog.filter(
			(_: number, i: number) => boxLog[i - (i % 2)] <= played,
		),
		stints: spans.flatMap(({ pid, spans: on }) => {
			const begun = on.filter(([from]) => from <= played);
			return begun.length > 0
				? [
						pid,
						begun.length,
						...begun.flatMap(([from, to]) => [from, Math.min(to, played + 1)]),
					]
				: [];
		}),
		periodEnds: (row as any).periodEnds.slice(0, Math.max(4, period + 1)),
		teams: row.teams.map((t: any) => {
			const won = t.tid === a.tid;
			return {
				...t,
				pts: won ? 0 : 1,
				ptsQtrs: [],
				won: t.won + (won ? -1 : 1),
				lost: t.lost + (won ? 1 : -1),
				players: t.players.map((p: any) => ({
					...p,
					injury:
						p.injury?.newThisGame && !gone.has(p.pid)
							? { type: "Healthy", gamesRemaining: 0 }
							: p.injury,
				})),
			};
		}),
	} as any;
};

test("every live game has its lines and props, and how it ended is in none of them", async () => {
	let hurt = 0;
	for (const part of [0.02, 0.5, 0.93]) {
		at(part);
		await forget();
		const now = await everything();
		assert.sameMembers(
			now.lines.map(({ gid }) => gid),
			gids,
		);
		if (part < 0.9) {
			for (const line of now.lines) {
				assert.isFalse(line.suspended);
				const { score } = scoreNow().find(({ gid }) => gid === line.gid)!;
				assert.isAbove(line.total!.line, score!.pts[0] + score!.pts[1]);
				assert.isDefined(line.spread);
			}
			for (const board of now.boards) {
				assert.isAtLeast(board!.home.players.length, 6);
				assert.isAtLeast(board!.away.teamProps.length, 3);
				for (const p of [...board!.home.players, ...board!.away.players]) {
					for (const row of p.props) {
						assert.isAbove(row.line, row.now!);
					}
				}
			}
		}

		// The same night, with other endings to it.
		const shown = (await getLiveShown())!;
		const real: Game[] = [];
		const men: Player[] = [];
		for (const gid of gids) {
			const row = (await idb.cache.games.get(gid))!;
			real.push(row);
			const changed = otherwise(row);
			await idb.cache.games.put(changed);
			rows.set(gid, structuredClone(changed));
			// (Whoever isn't hurt in it now, as he went in.)
			for (const [i, { players }] of row.teams.entries()) {
				for (const [j, { injury, pid }] of players.entries()) {
					if (
						injury.newThisGame &&
						!changed.teams[i]!.players[j].injury.newThisGame
					) {
						const p = (await idb.cache.players.get(pid))!;
						men.push(structuredClone(p));
						const went = shown.player(p);
						await idb.cache.players.put({
							...p,
							...structuredClone({
								injury: went.injury,
								injuries: went.injuries,
								ratings: went.ratings,
							}),
						});
					}
				}
			}
		}
		const scores = onScreen();
		await forget();
		onScreen = () => scores;
		assert.deepEqual(await everything(), now);
		hurt += men.length;
		for (const row of real) {
			await idb.cache.games.put(row);
			rows.set(row.gid, structuredClone(row));
		}
		for (const p of men) {
			await idb.cache.players.put(p);
		}
		await forget();
	}
	assert.isAbove(hurt, 0);
}, 120_000);

test("a screen ahead of the clock is what the lines go by, and none goes back", async () => {
	at(0.6);
	const later = scoreNow();
	at(0.4);
	await forget();
	const [first] = gids;
	const totalOf = async () =>
		(await liveLines(false)).find(({ gid }) => gid === first)!;
	const before = await totalOf();
	const { score } = later.find(({ gid }) => gid === first)!;
	noteLiveSeen({ [first!]: score! });
	const after = await totalOf();
	assert.notDeepEqual(after, before);
	noteLiveSeen({ [first!]: scoreNow().find((x) => x.gid === first)!.score! });
	assert.deepEqual(await totalOf(), after);
	// (Another league's, or a game that isn't on: nothing to it.)
	noteLiveSeen({ 999_999: score! });
	await forget();
	assert.deepEqual(await totalOf(), before);
});

test("a game whose screen has gone quiet is off the board, not gone", async () => {
	at(0.3);
	await forget();
	onScreen = () => scoreNow().map((game) => ({ ...game, off: true }));
	const { lines, boards } = await everything();
	assert.isTrue(lines.every(({ suspended }) => suspended));
	assert.isTrue(boards.every((board) => board!.suspended));
	onScreen = scoreNow;
});

const walletOf = async () => (await idb.cache.teams.get(TID))!.sportsbook!;
const shownWallet = async () =>
	walletShown(await walletOf(), await getLiveGate(), g.get("season"));
const bet = (market: SportsbookMarket, americanOdds: number, stake: number) =>
	placeBetSlip({
		tid: TID,
		picks: [{ market, stake, americanOdds, label: "A bet" }],
	});
const refused = async (placing: Promise<unknown>, why: RegExp) => {
	try {
		await placing;
	} catch (error) {
		assert.match((error as Error).message, why);
		return;
	}
	assert.fail("took it");
};

// Bets take a moment to place, and there's a basket every few seconds.
test("a line that has moved is taken only from whoever is no better off for it", async () => {
	let checked = 0;
	for (let part = 0.1; part < 0.55 && checked < 6; part += 0.02) {
		at(part);
		await forget();
		const before = await liveLines(false);
		vi.setSystemTime(Date.now() + 4000);
		for (const now of await liveLines(false)) {
			const was = before.find(({ gid }) => gid === now.gid);
			const by = Math.abs(
				(was?.spread?.line ?? Number.NaN) - (now.spread?.line ?? Number.NaN),
			);
			// (Much further, and it's no bet anybody wants. On a whole number, what
			// comes out a push makes it seem further than it is.)
			if (
				!was?.spread ||
				!now.spread ||
				!(by >= 1.5 && by <= 2.5) ||
				Number.isInteger(was.spread.line)
			) {
				continue;
			}
			checked += 1;
			for (const side of ["home", "away"] as const) {
				const line = (side === "home" ? 1 : -1) * was.spread.line;
				const given = (side === "home" ? 1 : -1) * now.spread.line;
				assert.strictEqual(
					await checkLiveBet(
						{ type: "gameSpread", gid: now.gid, pickTid: now[side].tid, line },
						was.spread[side],
					),
					line < given ? "stands" : "moved",
				);
				// (Never one that hasn't been up, however bad.)
				assert.strictEqual(
					await checkLiveBet(
						{
							type: "gameSpread",
							gid: now.gid,
							pickTid: now[side].tid,
							line: given - 30,
						},
						-110,
					),
					"moved",
				);
			}
		}
	}
	assert.isAtLeast(checked, 6);
}, 60_000);

test("a prop a moment old is taken by what he has now", async () => {
	at(0.4);
	await forget();
	const [gid] = gids;
	const before = (await liveBoard(gid!))!;
	const pointsNow = () => {
		const { score } = scoreNow().find((game) => game.gid === gid)!;
		return score!.pts[0] + score!.pts[1];
	};
	const from = pointsNow();
	while (pointsNow() < from + 3) {
		vi.setSystemTime(Date.now() + 1000);
	}
	const { score } = scoreNow().find((game) => game.gid === gid)!;
	const box = liveBox(liveBook(rows.get(gid!)!)!, score!);
	const has = new Map(box.teams.flat().map(({ pid, pts }) => [pid, pts]));
	let stood = 0;
	let all = 0;
	for (const { pid, props } of [
		...before.home.players,
		...before.away.players,
	]) {
		const row = props.find(({ stat }) => stat === "pts");
		if (!row) {
			continue;
		}
		const sides = [];
		for (const side of ["over", "under"] as const) {
			const { line } = row;
			sides.push(
				await checkLiveBet(
					{ type: "playerProp", gid: gid!, pid, stat: "pts", side, line },
					row[side],
				),
			);
		}
		all += 2;
		stood += sides.filter((x) => x === "stands").length;
		if ((has.get(pid) ?? 0) > row.line) {
			assert.deepEqual(sides, ["moved", "moved"]);
		}
	}
	// (One side of each, mostly: the other is a better bet than it was.)
	assert.isAbove(stood, all / 3);
	assert.isBelow(stood, all);
}, 60_000);

test("a parlay of picks from the same live game, and others", async () => {
	at(0.3);
	await forget();
	const lines = (await liveLines(false)).filter(
		({ moneyline, total }) => moneyline && total,
	);
	assert.isAtLeast(lines.length, 2);
	const [one, two] = lines;
	const { gid } = one!;
	const board: GamePropsBoard = (await liveBoard(gid))!;
	const [man] = board.home.players;
	const row = man!.props.find(({ stat }) => stat === "pts")!;
	const pick = (
		market: SportsbookMarket,
		americanOdds: number,
		label: string,
	) => ({ market, americanOdds, label, stake: 100 });
	const side = one!.moneyline!.home < one!.moneyline!.away ? "home" : "away";
	const picks = [
		pick(
			{ type: "gameMoneyline", gid, pickTid: one![side].tid },
			one!.moneyline![side],
			"Winner",
		),
		pick(
			{
				type: "gameTotal",
				gid: two!.gid,
				side: "over",
				line: two!.total!.line,
			},
			two!.total!.over,
			"Other game",
		),
		pick(
			{
				type: "playerProp",
				gid,
				pid: man!.pid,
				stat: "pts",
				side: "over",
				line: row.line,
			},
			row.over,
			"His points",
		),
		pick(
			{ type: "gameTotal", gid, side: "over", line: one!.total!.line },
			one!.total!.over,
			"Total",
		),
	];
	const markets = picks.map(({ market }) => market);
	const links = (await quoteParlayLinks(markets))!;
	// (Only the first game's go together, his points and the total most.)
	assert.deepEqual(links[1], [0]);
	assert.strictEqual(links[2]![1], 0);
	assert.isAbove(links[3]![2]!, 0);
	const stake = 100;
	const place = (more: object) =>
		placeBetSlip({ tid: TID, picks, parlay: true, stake, links, ...more });

	// The book's own links, or it's not a price it gave.
	await refused(place({ links: undefined }), /moved/);
	await refused(
		place({ links: links.map((row) => row.map(() => -0.5)) }),
		/moved/,
	);
	// Can't both win.
	const under = pick(
		{ type: "gameTotal", gid, side: "under", line: one!.total!.line },
		one!.total!.under,
		"Under",
	);
	await refused(
		place({ picks: [...picks, under] }),
		/Total and Under can't both win/,
	);

	// Priced anew meanwhile: the one a moment old still goes.
	await quoteParlayLinks(markets);
	const start = (await shownWallet()).balance;
	await place({});
	const [placed] = (await shownWallet()).bets;
	assert.strictEqual((await shownWallet()).balance, start - stake);
	assert.strictEqual(placed!.label, "4-leg parlay");
	assert.deepEqual(placed!.links, links);
	assert.strictEqual(
		placed!.decimalOdds,
		parlayDecimalOdds(
			picks.map(({ americanOdds, market }) => ({
				americanOdds,
				gid: marketGid(market),
			})),
			links,
		),
	);

	// Graded in the file, and shown as it was till they're over.
	await settleBets();
	const held = await shownWallet();
	assert.strictEqual(held.bets.length, 1);
	assert.strictEqual(held.bets[0]!.decimalOdds, placed!.decimalOdds);
	assert.strictEqual(held.balance, start - stake);

	const t = (await idb.cache.teams.get(TID))!;
	t.sportsbook = { balance: start, bets: [], history: [] };
	await idb.cache.teams.put(t);
}, 120_000);

test("bets go in at the prices up, and are paid in sight only when it's over", async () => {
	at(0.35);
	await forget();
	// (Any game that isn't out of reach.)
	const line = (await liveLines(false)).find(({ moneyline }) => moneyline)!;
	const { gid } = line;
	const board: GamePropsBoard = (await liveBoard(gid))!;
	const start = (await shownWallet()).balance;

	const total = {
		type: "gameTotal" as const,
		gid,
		side: "over" as const,
		line: line.total!.line,
	};
	const [man] = board.home.players;
	const [row] = man!.props;
	const prop = {
		type: "playerProp" as const,
		gid,
		pid: man!.pid,
		stat: row!.stat as any,
		side: "over" as const,
		line: row!.line,
	};
	await bet(total, line.total!.over, 100);
	await bet({ ...total, side: "under" }, line.total!.under, 100);
	await bet(
		{ type: "gameMoneyline", gid, pickTid: line.home.tid },
		line.moneyline!.home,
		100,
	);
	await bet(
		{
			type: "gameSpread",
			gid,
			pickTid: line.away.tid,
			line: -line.spread!.line,
		},
		line.spread!.away,
		100,
	);
	await bet(prop, row!.over, 100);
	await bet(
		{
			type: "teamGameProp",
			gid,
			tid: line.home.tid,
			stat: "pts",
			side: "under",
			line: board.home.teamProps.find(({ stat }) => stat === "pts")!.line,
		},
		board.home.teamProps.find(({ stat }) => stat === "pts")!.under,
		100,
	);
	assert.strictEqual((await shownWallet()).bets.length, 6);
	assert.strictEqual((await shownWallet()).balance, start - 600);

	// Not at a line, or a price, that isn't up.
	await refused(bet({ ...total, line: total.line - 1 }, -110, 100), /moved/);
	await refused(bet(total, line.total!.over + 40, 100), /moved/);
	await refused(bet({ ...prop, line: prop.line - 1 }, row!.over, 100), /moved/);
	// (Nor on a game in the file nobody has said is on.)
	onScreen = () => [];
	await refused(bet(total, line.total!.over, 100), /no longer/);
	onScreen = scoreNow;
	assert.strictEqual((await shownWallet()).bets.length, 6);

	// Graded in the file, and none of it to be seen, or bet with.
	await settleBets();
	assert.strictEqual((await walletOf()).bets!.length, 0);
	assert.isAbove((await walletOf()).balance, start - 600);
	const held = await shownWallet();
	assert.strictEqual(held.bets.length, 6);
	assert.isTrue(held.bets.every(({ result }) => result === undefined));
	assert.strictEqual(held.balance, start - 600);
	await refused(
		bet(total, line.total!.over, held.balance + 1),
		/balance|enough|funds/i,
	);

	// A few baskets on, what was up is not taken any more.
	at(0.5);
	await refused(bet(total, line.total!.over, 100), /moved/);
	await refused(bet(prop, row!.over, 100), /moved|no longer/);

	// Over: graded by the box score, and there.
	vi.setSystemTime(
		Math.max(...liveClockGames().map(({ endsAt }) => endsAt)) + 1000,
	);
	assert.deepEqual(await liveLines(false), []);
	assert.isUndefined(await liveBoard(gid));
	const { bets, history, balance } = await shownWallet();
	assert.strictEqual(bets.length, 0);
	assert.strictEqual(history.length, 6);
	assert.strictEqual(balance, (await walletOf()).balance);
	const { teams } = rows.get(gid)!;
	const points = teams[0]!.pts + teams[1]!.pts;
	const over = history.find(
		({ market }) => market.type === "gameTotal" && market.side === "over",
	)!;
	assert.strictEqual(over.result, points > total.line ? "won" : "lost");
}, 120_000);

test("a same game parlay on a game to come goes in at the price quoted", async () => {
	const row = (await season.getSchedule()).find(
		({ homeTid, awayTid }) => homeTid >= 0 && awayTid >= 0,
	)!;
	const board = (await getGameProps(row.gid))!;
	const { gid, home, main } = board;
	const [man] = home.players;
	const pts = man!.props.find(({ stat }) => stat === "pts")!;
	const picks = [
		{
			market: {
				type: "gameSpread" as const,
				gid,
				pickTid: home.tid,
				line: main!.spread!.line,
			},
			americanOdds: main!.spread!.home,
			label: "Cover",
			stake: 50,
		},
		{
			market: {
				type: "playerProp" as const,
				gid,
				pid: man!.pid,
				stat: "pts" as const,
				side: "over" as const,
				line: pts.line,
			},
			americanOdds: pts.over,
			label: "Points",
			stake: 50,
		},
	];
	const links = (await quoteParlayLinks(picks.map(({ market }) => market)))!;
	const { bets } = await placeBetSlip({
		tid: TID,
		picks,
		parlay: true,
		stake: 50,
		links,
	});
	const placed = bets.at(-1)!;
	assert.strictEqual(placed.label, "2-leg same game parlay");
	const product = picks.reduce(
		(d, { americanOdds }) => d * americanToDecimal(americanOdds),
		1,
	);
	// (His points and his team covering come in together: less than the two
	// multiplied.)
	assert.isAbove(links[1]![0]!, 0);
	assert.isBelow(placed.decimalOdds, product);
	assert.isAbove(placed.decimalOdds, product / 2);
}, 60_000);
