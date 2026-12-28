import { afterAll, assert, beforeAll, test, vi } from "vitest";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { clockReaches, type LeagueClock } from "../../../common/leagueClock.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { liveBook, liveFacts } from "../../../common/liveFacts.ts";
import { roomNow, setRoomClockOffset } from "../../../common/roomClock.ts";
import type { MpLiveGame } from "../../../common/types.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import {
	type LivePage,
	pageLeaks,
	readPages,
} from "../../../test/livePages.ts";
import {
	applyPayloads,
	captureWrites,
	copyInto,
	differences,
	dump,
	loadLeague,
} from "../../../test/twoDevices.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { connectLeague, idb } from "../../db/index.ts";
import {
	liveClockGame,
	liveClockGames,
	liveClockGids,
} from "../../util/clockGames.ts";
import { gamesGoingIn } from "../../util/gamesGoingIn.ts";
import { g } from "../../util/index.ts";
import { getLiveGate } from "../../util/liveGameGate.ts";
import { closeClockDay, getClockDay, simTips } from "../game/clockDay.ts";
import { league, phase, season } from "../index.ts";
import {
	getFollowedBroadcastPayload,
	leaveLiveBroadcast,
	liveWatchFree,
	setAllLiveOpen,
	watchLiveBroadcast,
} from "./connect.ts";
import { clockGamesShown } from "./clockLive.ts";
import { buildGlance } from "./glance.ts";

// A NIGHT PLAYED OUT LIVE BY THE LEAGUE'S CLOCK, ON THREE DEVICES: the one in
// charge of simming sims each game at its tip and ends the day with the late
// ones still on; a league mate's gets it all a moment later, with its own
// clock an hour and a half fast; and one comes in only after the day has
// ended. At every second each has the same games live, at the same score and
// time; no page gives one away before it's over, on any of them; and then
// every page has it.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

const LEADER = 9961;
const MATE = 9962;
const LATECOMER = 9963;

const START = 1_800_000_000_000;
const DAY_MS = 20 * 60_000;
const DELIVERY_MS = 3000;

const PAGES = [
	"awardRaces",
	"history",
	"injuries",
	"leaders",
	"playerFeats",
	"playerStats",
	"powerRankings",
	"standings",
	"teamStats",
];
const PICKED_PAGES = ["player", "playerGameLog", "roster"];

// The room's time, on the device being looked at.
let fast = 0;
const setTime = (at: number) => {
	vi.setSystemTime(at + fast);
	setRoomClockOffset(-fast);
};
const device = async (lid: number, clockFastBy: number, at: number) => {
	fast = clockFastBy;
	setTime(at);
	await loadLeague(lid);
};

// What the screen has of the live games, each second till `to`: the clocks and
// scores, and the rest there is to say of each (what it went in with too).
const watchScreen = async (from: number, to: number) => {
	const out = new Map<number, string>();
	const rows = await idb.cache.games.getAll();
	const live = new Set(liveClockGids());
	const books = new Map(
		rows
			.filter(({ gid }) => live.has(gid))
			.map((row) => [row.gid, liveBook(row)!]),
	);
	const wentIn = await gamesGoingIn(rows.filter(({ gid }) => live.has(gid)));
	// (How good its teams are goes with it, never past all or nothing.)
	for (const { quality } of wentIn.values()) {
		assert(quality !== undefined && quality > 0 && quality < 1);
	}
	for (let at = from; at < to; at += 1000) {
		setTime(at);
		const games: MpLiveGame[] = clockGamesShown(
			liveClockGames(),
			roomNow(),
			undefined,
		);
		out.set(
			at,
			games
				.map(
					({ gid, label, score }) =>
						`${gid} ${label} ${score!.pts.join("-")} ${score!.q} ${score!.clock} ${JSON.stringify(liveFacts(books.get(gid)!, score!))} ${JSON.stringify(wentIn.get(gid))}`,
				)
				.join("; "),
		);
	}
	return out;
};

const tipsOf = (games: { tip?: number }[]) =>
	[...new Set(games.map(({ tip }) => tip!))].sort((a, b) => a - b);

// Plays on to a night with four games or more that tip within so many minutes
// of its first, at so many times, once every team has played five (before that,
// Team Stats fills up with teams at their first game, and ten men or more are
// tied for a lead). Its later ones are called off: hardly a night has no late
// game on the real calendar.
const toNight = async ({
	minutes,
	tips,
}: {
	minutes: number;
	tips: number;
}) => {
	const { play } = (await import("../game/index.ts")).default;
	for (let i = 0; i < 60; i++) {
		const games = await season.getSchedule(true);
		const first = tipsOf(games)[0]!;
		const early = games.filter(({ tip }) => tip! - first <= minutes);
		const played = Map.groupBy(
			(await idb.cache.games.getAll()).flatMap(({ teams }) => teams),
			({ tid }) => tid,
		);
		if (
			played.size === g.get("numActiveTeams") &&
			[...played.values()].every((games) => games.length >= 5) &&
			early.length >= 4 &&
			tipsOf(early).length >= tips
		) {
			for (const { gid } of games.filter((game) => !early.includes(game))) {
				await idb.cache.schedule.delete(gid);
			}
			return early;
		}
		await play(1, conditions);
	}
	throw new Error("No such night in 60 days");
};

// Reads the pages: the league's, and those of a team and one of its men.
const reader = async (tid: number) => {
	const { abbrev } = g.get("teamInfoCache")[tid]!;
	const [man] = await idb.cache.players.indexGetAll("playersByTid", tid);
	const params = {
		team: `${abbrev}_${tid}`,
		pid: String(man!.pid),
		season: String(g.get("season")),
	};
	const pages: Record<string, LivePage> = Object.fromEntries([
		...PAGES.map((id) => [id, { id, params: {} }]),
		...PICKED_PAGES.map((id) => [id, { id, params }]),
	]);
	// (Links have each device's own number for the league.)
	return async (): ReturnType<typeof readPages> => {
		// (And the league at a glance, which the phones' widgets read.)
		const glance: Partial<Awaited<ReturnType<typeof buildGlance>>> =
			await buildGlance();
		delete glance.league;
		// (The days still to come, which the day's end moves on.)
		delete glance.days;
		delete glance.date;
		return JSON.parse(
			JSON.stringify({ ...(await readPages(pages)), glance }).replaceAll(
				/\/l\/\d+\//g,
				"/l/0/",
			),
		);
	};
};

type Pages = Awaited<ReturnType<typeof readPages>>;
const leaksIn = (before: Pages, now: Pages) =>
	pageLeaks(before, now, {
		// (A player's teammates, listed by their trade value.)
		// (Injuries heal by the day, once it has ended.)
		// (KNOWN GAP: a player's mood goes by his team's record with tonight's
		// game in it, so whether he'd sign can change while it's on.)
		allowed: [
			/\.customMenu\./,
			/injury\.\w+Remaining$/,
			/^injuries.*\.days$/,
			/\.willingToSign$/,
		],
	});

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(41);
	(idb as any).league = undefined;
	vi.useFakeTimers({ toFake: ["Date"], now: START });
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	vi.useRealTimers();
	setRoomClockOffset(0);
	changeTracker.disable();
	changeTracker.reset();
});

test("every device has the same games live, second by second, and nothing gives them away", async () => {
	await createArenaLeague(LEADER);
	await league.setGameAttributes({ nbaCalendar: true });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	// (No roster moves between days: see liveGameGate.pages.league.test.ts.)
	await league.setGameAttributes({ aiTradesFactor: 0, userTids: [0] });
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.FREE_AGENT,
	)) {
		await idb.cache.players.delete(p.pid);
	}
	// To a night whose games are all on together for a while, a few tips in it.
	const today = await toNight({ minutes: 105, tips: 3 });
	// (Nobody hurt yet: the games an injury has left go down at the tip.)
	for (const p of await idb.cache.players.getAll()) {
		if (p.injury.gamesRemaining > 0) {
			p.injury = { type: "Healthy", gamesRemaining: 0 };
			await idb.cache.players.put(p);
		}
	}
	const t = (await idb.cache.teams.get(0))!;
	t.simAtTip = true;
	await idb.cache.teams.put(t);
	await idb.cache.flush();
	for (const lid of [MATE, LATECOMER]) {
		const other = await connectLeague(lid);
		await copyInto(idb.league, other);
		other.close();
	}

	const { homeTid, day } = today[0]!;
	const read = await reader(homeTid);
	const before = await read();
	const leaks = async () => leaksIn(before, await read());

	// The one in charge: each tip as it comes, and the day's end with games on.
	const start = (await getClockDay())!;
	const clock: LeagueClock = {
		opensAt: START,
		closesAt: START + DAY_MS,
		fromEt: start.fromEt,
	};
	const steps: { at: number; payloads: string[] }[] = [];
	const tips = tipsOf(today);
	const screen = new Map<number, string>();
	const watch = async (from: number, to: number) => {
		for (const [at, line] of await watchScreen(from, to)) {
			screen.set(at, line);
		}
	};
	for (const [i, through] of tips.entries()) {
		const at = Math.ceil(clockReaches(clock, through));
		setTime(at);
		const payloads = await captureWrites(() =>
			simTips({ key: start.key, through, clock }, conditions),
		);
		steps.push({ at, payloads });
		await watch(
			at,
			i + 1 < tips.length ? clockReaches(clock, tips[i + 1]!) : at,
		);
	}
	const allTipped = steps.at(-1)!.at;
	setTime(allTipped);
	assert.strictEqual(liveClockGames().length, today.length);
	assert.deepEqual(await leaks(), []);
	const closeAt = allTipped + 5000;
	await watch(allTipped, closeAt);
	setTime(closeAt);
	const down = await captureWrites(() => closeClockDay(start.key, conditions));
	assert.strictEqual(g.get("lastDailyCountdownDay")!.day, day);
	assert.strictEqual(liveClockGames().length, today.length);
	assert.deepEqual(await leaks(), []);
	steps.push({ at: closeAt, payloads: down });
	const ends = liveClockGames()
		.map(({ endsAt }) => endsAt)
		.sort((a, b) => a - b);
	// The last of them, watched from where it is.
	const last = liveClockGames().find(({ endsAt }) => endsAt === ends.at(-1))!;
	assert.isTrue(liveWatchFree());
	assert.isTrue(await watchLiveBroadcast(last.gid));
	// (Its page is up: today's, opened in another tab, leaves it be.)
	assert.isFalse(liveWatchFree());
	const watched = getFollowedBroadcastPayload()!;
	assert.strictEqual(watched.gid, last.gid);
	assert.isAbove(watched.playByPlay.length, 200);
	assert.isDefined(watched.boxScore.frozenRatings);
	leaveLiveBroadcast(last.gid);
	assert.isTrue(liveWatchFree());
	// (Out of it, the game is as live as it was.)
	assert.isTrue((await getLiveGate()).hidden.has(last.gid));
	assert.isDefined(liveClockGame(last.gid));
	// (The Live Games page, left with its next game still on its way: not
	// opened after all. Up, it is.)
	const other = liveClockGames().find(({ gid }) => gid !== last.gid)!;
	setAllLiveOpen(true);
	const going = watchLiveBroadcast(other.gid, true);
	setAllLiveOpen(false);
	assert.isFalse(await going);
	assert.notStrictEqual(getFollowedBroadcastPayload()?.gid, other.gid);
	setAllLiveOpen(true);
	assert.isTrue(await watchLiveBroadcast(other.gid, true));
	assert.strictEqual(getFollowedBroadcastPayload()?.gid, other.gid);
	assert.isTrue(liveWatchFree());
	assert.isFalse(liveWatchFree({ hostID: 2 }));
	setAllLiveOpen(false);
	leaveLiveBroadcast(other.gid);

	const over = ends.at(-1)! + 2000;
	await watch(closeAt, over);
	setTime(over);
	const after = await read();
	assert.isNotEmpty(pageLeaks(before, after));
	const leader = await dump(idb.league);

	// What its screen had: the late ones on for a good while past the day's end,
	// each score only ever going up, and gone at the last one's.
	assert.isAbove(ends.at(-1)! - closeAt, 60_000);
	assert.strictEqual([...screen.values()].at(-1), "");
	assert.isAbove(new Set(screen.values()).size, 300);

	// The league mate's: a few seconds behind, its own clock an hour and a half
	// fast and put right by the room's.
	await device(MATE, 90 * 60_000, START);
	assert.deepEqual([...liveClockGids()], []);
	let compared = 0;
	for (const [i, { at, payloads }] of steps.entries()) {
		const here = at + DELIVERY_MS;
		setTime(here);
		await applyPayloads(payloads);
		if (at >= allTipped) {
			assert.deepEqual(await leaks(), []);
		}
		for (const [t2, line] of await watchScreen(
			// (On the leader's seconds.)
			at + DELIVERY_MS,
			steps[i + 1]?.at ?? over,
		)) {
			assert.strictEqual(line, screen.get(t2));
			compared += 1;
		}
	}
	assert.isAbove(compared, 300);
	setTime(over);
	assert.deepEqual(differences(leader, await dump(idb.league)), []);
	assert.deepEqual(pageLeaks(after, await read()), []);

	// The one that slept through the tips and the day's end, and is opened with
	// the games on.
	await device(LATECOMER, -40_000, closeAt);
	for (const { payloads } of steps) {
		await applyPayloads(payloads);
	}
	// (And opened again, as after a reload.)
	await loadLeague(LATECOMER);
	assert.strictEqual(liveClockGames().length, today.length);
	assert.deepEqual(await leaks(), []);
	for (const [at, line] of await watchScreen(closeAt, over)) {
		assert.strictEqual(line, screen.get(at));
	}
	setTime(over);
	assert.deepEqual(pageLeaks(after, await read()), []);
}, 600_000);

// A day starts half an hour before its first tip, so a night's late games are
// often still on when the next one's first go up.
test("the next day's first games tip with the last of the night before's still on: neither is given away", async () => {
	await device(LEADER, 0, START + 3 * DAY_MS);
	assert.lengthOf(liveClockGames(), 0);
	// To a night whose games are all still on when the last of them tips.
	const today = await toNight({ minutes: 90, tips: 1 });
	// (Plenty hurt, for their injuries to stay out of sight.)
	await league.setGameAttributes({ injuryRate: g.get("injuryRate") * 15 });
	const read = await reader(today[0]!.homeTid);

	const night = (await getClockDay())!;
	const clock: LeagueClock = {
		opensAt: roomNow(),
		closesAt: roomNow() + DAY_MS,
		fromEt: night.fromEt,
	};
	const last = Math.max(...night.tips);
	setTime(Math.ceil(clockReaches(clock, last)));
	await simTips({ key: night.key, through: last, clock }, conditions);
	setTime(roomNow() + 1000);
	await closeClockDay(night.key, conditions);
	const late = new Set(liveClockGids());
	assert.isNotEmpty([...late]);
	const hurt = (await idb.cache.games.getAll())
		.filter(({ gid }) => late.has(gid))
		.flatMap(({ teams }) => teams.flatMap(({ players }) => players))
		.filter((p) => p.injury?.newThisGame);
	assert.isNotEmpty(hurt);
	// (With the day ended: so many hurt, some are healed by it.)
	const ended = await read();

	const next = (await getClockDay())!;
	assert.notEqual(next.key, night.key);
	const nextClock: LeagueClock = {
		opensAt: roomNow(),
		// (A short day, to have every one of them still on at its first tip.)
		closesAt: roomNow() + DAY_MS / 4,
		fromEt: next.fromEt,
	};
	const first = Math.min(...next.tips);
	setTime(Math.ceil(clockReaches(nextClock, first)));
	await simTips(
		{ key: next.key, through: first, clock: nextClock },
		conditions,
	);
	const live = liveClockGids();
	assert.isAbove(live.size, late.size);
	assert.isTrue([...late].every((gid) => live.has(gid)));
	assert.deepEqual(leaksIn(ended, await read()), []);
}, 600_000);
