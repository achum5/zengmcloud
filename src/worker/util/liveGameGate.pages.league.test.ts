import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import { game, phase, season } from "../core/index.ts";
import setGameAttributes from "../core/league/setGameAttributes.ts";
import {
	setLiveClockProvider,
	setLiveSpoilerProvider,
} from "./liveSpoilers.ts";
import { getLiveShown } from "./liveGameShown.ts";
import {
	releaseHeldNotifications,
	showOrHoldNotification,
} from "./liveNotifications.ts";
import {
	diff,
	type LivePage,
	pageLeaks,
	readPages,
} from "../../test/livePages.ts";

// EVERY PAGE, WITH A DAY'S GAMES STILL BEING PLAYED LIVE: a real league plays
// a day - its games simmed in full, then the day closed after them, as at
// midnight on the real clock - and with all of them held back as still live,
// before the close and after it, each page must read exactly as it did
// before the day was played. What a day moves on that says nothing of how a
// game went (the money, the moods the money and records feed, injuries
// healing, the date) is let through by name (livePages.ts); anything else that
// differs is a game giving itself away.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

// Pages opened as their links do, and the ones that need a team or a player
// to open with (picked: one whose game is held back).
const PAGES = [
	"awardRaces",
	"awardSettings",
	"colleges",
	"countries",
	"draftHistory",
	"frivolitiesDraftClasses",
	"frivolitiesDraftPosition",
	"frivolitiesJerseyNumbers",
	"gmHistory",
	"headToHeadAll",
	"history",
	"injuries",
	"leaders",
	"leagueStats",
	"news",
	"newTeam",
	"playerFeats",
	"playerRatings",
	"playerStats",
	"playoffs",
	"powerRankings",
	"sportsbook",
	"standings",
	"teamRecords",
	"teamStatDists",
	"teamStats",
	"watchList",
];
const PICKED_PAGES = [
	"draftTeamHistory",
	"lineups",
	"player",
	"playerGameLog",
	"relatives",
	"roster",
	"teamHistory",
];
// The Sportsbook: win totals and award races exactly as before the games. The
// boards that also read a player's value or the night's own measure of the
// teams (playoffStrength.ts) may move a hair: a point of chance or so.
const impliedChance = (odds: number) =>
	100 * (odds < 0 ? -odds / (100 - odds) : 100 / (100 + odds));
const pricesOf = (board: any) => {
	const out: Record<string, number> = {};
	const add = (name: string, rows: any[]) => {
		for (const row of rows) {
			out[`${name} ${row.pid ?? row.tid}`] = impliedChance(row.americanOdds);
		}
	};
	add("title", board.championship);
	for (const conf of board.conferences) {
		add(conf.name, conf.teams);
	}
	for (const div of board.divisions) {
		add(div.name, div.teams);
	}
	add("rookies", board.allRookie);
	return out;
};
const bookLeaks = (before: any, now: any) => {
	const out: string[] = [];
	for (const key of ["liveHold", "winTotals", "awards"]) {
		diff(before.board[key], now.board[key], key, out);
	}
	const a = pricesOf(before.board);
	const b = pricesOf(now.board);
	for (const key of new Set([...Object.keys(a), ...Object.keys(b)])) {
		if (Math.abs((a[key] ?? 0) - (b[key] ?? 0)) > 1.5) {
			out.push(`${key}: ${a[key]} -> ${b[key]}`);
		}
	}
	return out;
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(23);
	(idb as any).league = undefined;
	await createArenaLeague(9411);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await game.play(12, conditions);
	// (No trades or signings between days: a roster move changes the
	// advanced stats rebuilt for the shown games, which isn't the games.)
	await setGameAttributes({ aiTradesFactor: 0 });
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.FREE_AGENT,
	)) {
		await idb.cache.players.delete(p.pid);
	}
	await idb.cache.flush();
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	setLiveSpoilerProvider(undefined);
	setLiveClockProvider(undefined);
});

test("every page reads as before the day while its games are live", async () => {
	const today = await season.getSchedule(true);
	const gids = today.map((x) => x.gid);
	assert.isAbove(gids.length, 0);
	const tid = today[0]!.homeTid;
	const players = await idb.cache.players.indexGetAll("playersByTid", tid);
	const { abbrev } = g.get("teamInfoCache")[tid]!;
	const picked = {
		team: `${abbrev}_${tid}`,
		pid: String(players[0]!.pid),
		season: String(g.get("season")),
	};

	const pages: Record<string, LivePage> = Object.fromEntries([
		...PAGES.map((id) => [id, { id, params: {} }]),
		...PICKED_PAGES.map((id) => [id, { id, params: picked }]),
	]);

	const before = await readPages(pages);
	const { sportsbook, ...beforeRest } = before;
	const leaksNow = async () => {
		const now = await readPages(pages);
		return [
			...pageLeaks(beforeRest, now),
			...bookLeaks(sportsbook, now.sportsbook),
		].slice(0, 40);
	};
	const { board } = sportsbook as any;
	assert.isNotEmpty(board.championship);
	assert.isNotEmpty(board.awards);

	// The games are in the file, their day not closed yet.
	setLiveClockProvider(() => new Set(gids));
	await game.play(1, conditions, undefined, undefined, { holdDayClose: true });
	assert.isDefined(g.get("dayCloseDue"));
	assert.deepEqual(await leaksNow(), []);

	// The day closes with the games still on.
	await game.closeDay(conditions);
	assert.isUndefined(g.get("dayCloseDue"));
	assert.deepEqual(await leaksNow(), []);

	// A man traded while his game is still on: his numbers, and his old
	// teammates', stay as they were going into it.
	const pid = players.reduce((best, p) =>
		(p.stats.at(-1)?.min ?? 0) > (best.stats.at(-1)?.min ?? 0) ? p : best,
	).pid;
	const advanced = async () => {
		const shown = await getLiveShown();
		return (await idb.cache.players.getAll())
			.filter((p) => pids.has(p.pid))
			.map((p) => {
				const row = shown!.player(p).stats.at(-1)!;
				return [p.pid, row.per, row.vorp, row.ows, row.dws, row.obpm, row.dbpm];
			});
	};
	const pids = new Set(players.map((p) => p.pid));
	const traded = await idb.cache.players.get(pid);
	const going = await advanced();
	const moved = async () => {
		const d: string[] = [];
		diff(going, await advanced(), "", d);
		return d;
	};
	const otherTid = today.find((x) => x.homeTid !== tid)!.homeTid;
	await idb.cache.players.put({ ...traded!, tid: otherTid });
	assert.deepEqual(await moved(), []);
	await idb.cache.players.put({ ...traded!, tid: PLAYER.FREE_AGENT });
	assert.deepEqual(await moved(), []);
	await idb.cache.players.put(traded!);

	// A pop-up that gives one of the games away waits till it's over.
	const popped: string[] = [];
	const pop = (text: string) =>
		showOrHoldNotification({ text, type: "gameWon" }, () => {
			popped.push(text);
		});
	const story = `<a href="/l/1/game_log/${abbrev}/${picked.season}/${gids[0]}">won</a>`;
	await pop(story);
	await pop("Something else");
	await releaseHeldNotifications();
	assert.deepEqual(popped, ["Something else"]);

	// And once they're over, the day's results are there.
	setLiveClockProvider(undefined);
	await releaseHeldNotifications();
	assert.deepEqual(popped, ["Something else", story]);
	const over = pageLeaks(before, await readPages(pages));
	for (const id of [
		"standings",
		"roster",
		"teamStats",
		"sportsbook.board.winTotals",
	]) {
		assert.isTrue(
			over.some((line) => line.startsWith(id)),
			id,
		);
	}
}, 600_000);
