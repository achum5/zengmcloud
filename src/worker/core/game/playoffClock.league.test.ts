import { afterAll, assert, beforeAll, test, vi } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import {
	planClock,
	type ClockTurn,
	type LeagueClock,
} from "../../../common/leagueClock.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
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
import { liveClockGames } from "../../util/clockGames.ts";
import { g } from "../../util/index.ts";
import { game, league, phase, season } from "../index.ts";
// (Says what is still being played live.)
import "../sync/connect.ts";
import {
	clearRoomAutoPlay,
	setRoomAutoPlay,
} from "../sync/roomAutoPlayClock.ts";
import { closeClockDay, getClockDay, simTips } from "./clockDay.ts";

// A WHOLE POSTSEASON ON THE REAL CLOCK, ON TWO DEVICES, from the season's last
// night to the title: the one in charge of simming plays the games as they
// tip, and a league mate his own - before the night, during it, at the very
// moment another tips (neither knowing of the other's), or long after the
// clock has run out. No night ends without his game, none starts with last
// night's still live, every night ends once, and both have the same league.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

const LEADER = 9971;
const MATE = 9972;
const START = 1_800_000_000_000;
const STRETCH = 20 * 60_000;

const blockAt = (now: number) => {
	const opensAt = START + Math.floor((now - START) / STRETCH) * STRETCH;
	return { opensAt, closesAt: opensAt + STRETCH };
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(29);
	(idb as any).league = undefined;
	vi.useFakeTimers({ toFake: ["Date"], now: START });
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	vi.useRealTimers();
	clearRoomAutoPlay();
	changeTracker.disable();
	changeTracker.reset();
});

// The league mate's device while the other goes on: what each has yet to hear.
let on = LEADER;
const inbox: Record<number, string[][]> = { [LEADER]: [], [MATE]: [] };
const load = async (lid: number) => {
	if (on !== lid) {
		await loadLeague(lid);
		on = lid;
	}
};
const other = () => (on === LEADER ? MATE : LEADER);
const act = async (action: () => Promise<unknown>) => {
	const payloads = await captureWrites(action);
	if (payloads.length > 0) {
		inbox[other()]!.push(payloads);
	}
};
// Everything each has sent gets to the other, and what that puts right.
const hearAll = async () => {
	while (inbox[LEADER]!.length > 0 || inbox[MATE]!.length > 0) {
		if (inbox[on]!.length === 0) {
			await load(other());
		}
		const payloads = inbox[on]!.shift()!;
		await act(() => applyPayloads(payloads));
	}
};

// (Each device numbers its own news items: two games simmed at the same moment
// have the same numbers, and only the news of them differs.)
const differs = (...leagues: Parameters<typeof differences>) =>
	differences(...leagues).filter((problem) => !problem.startsWith("events "));

type When = "before" | "during" | "sameTime" | "late";
const WHENS: When[] = ["sameTime", "late", "during", "before"];

test("from the season's last night to the title", async () => {
	await createArenaLeague(LEADER);
	await league.setGameAttributes({
		nbaCalendar: true,
		numGamesPlayoffSeries: [3, 3, 3, 3],
		userTids: [0],
		userTid: 0,
	});
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await game.play(4, conditions);
	// The season's last night is one with late games.
	let today = await season.getSchedule(true);
	while (today.length < 5) {
		await game.play(1, conditions);
		today = await season.getSchedule(true);
	}
	for (const row of await idb.cache.schedule.getAll()) {
		if (row.day > today[0]!.day) {
			await idb.cache.schedule.delete(row.gid);
		}
	}
	// (The device in charge leaves its own games to the clock.)
	const mine = (await idb.cache.teams.get(0))!;
	mine.simAtTip = true;
	await idb.cache.teams.put(mine);
	await idb.cache.flush();
	const mate = await connectLeague(MATE);
	await copyInto(idb.league, mate);
	mate.close();

	let now = START + 1000;
	let turn: ClockTurn | undefined;
	let nights = 0;
	let own: { gid: number; when: When; day: number } | undefined;
	let playIns = 0;
	const missed: number[] = [];
	const seen = new Set<string>();

	const playOwn = async () => {
		await load(MATE);
		await act(() => game.play(1, conditions, own!.gid));
		assert.isDefined(await idb.cache.games.get(own!.gid));
		own = undefined;
	};

	for (let i = 0; i < 2000 && g.get("phase") !== PHASE.DRAFT_LOTTERY; i++) {
		vi.setSystemTime(now);
		await load(LEADER);
		let day = (await getClockDay())!;
		assert.isDefined(day);

		if (!seen.has(day.key)) {
			seen.add(day.key);
			if (g.get("phase") === PHASE.PLAYOFFS) {
				// A new night: one of its games is a league mate's.
				today = await season.getSchedule(true);
				nights += 1;
				const { currentRound } = (await idb.cache.playoffSeries.get(
					g.get("season"),
				))!;
				playIns += currentRound === -1 ? 1 : 0;
				const when = WHENS[nights % WHENS.length]!;
				own = {
					// (The first of the play-in's second games: its winner has a spot
					// in the first round to go to.)
					gid: today[nights % today.length]!.gid,
					// (The night's only game has nothing to be played alongside.)
					when: today.length === 1 && when !== "before" ? "late" : when,
					day: today[0]!.day,
				};
				const { homeTid } = today.find(({ gid }) => gid === own!.gid)!;
				await act(async () => {
					await league.setGameAttributes({
						userTids: [...new Set([0, homeTid])],
					});
					// (The other user's, on the nights it isn't his: at its tip.)
					const t = (await idb.cache.teams.get(0))!;
					t.simAtTip = homeTid !== 0;
					await idb.cache.teams.put(t);
				});
				await hearAll();
				if (own.when === "before") {
					await playOwn();
					await hearAll();
				}
				await load(LEADER);
				day = (await getClockDay())!;
			}
		}

		const plan = planClock({ now, day, turn, blockAt });
		turn = plan.turn;
		// (What the scheduler shares with the room.)
		setRoomAutoPlay({
			enabled: true,
			nextRunAt: plan.clock?.closesAt,
			rules: [],
			scheduleRules: [],
			...(plan.clock ? { clock: plan.clock } : {}),
			...(day.waits ? { waitsFor: day.waits.tids } : {}),
		});

		if (plan.step.type === "tips") {
			const { through } = plan.step;
			if (day.waits) {
				const dayNumber = Number(day.key.split(":")[1]);
				assert.isTrue(
					liveClockGames().every((live) => live.day === dayNumber),
					"tipped with an earlier night's games still live",
				);
			}
			const last = day.tips.every((tip) => tip <= through);
			await act(() =>
				simTips(
					{ key: day.key, through, clock: plan.clock as LeagueClock },
					conditions,
				),
			);
			if (own?.when === "sameTime" && last) {
				// His, before either device has heard of the other's.
				await playOwn();
				await hearAll();
				await load(LEADER);
				assert.isUndefined(g.get("dayCloseDue"));
				assert.isTrue((await getClockDay())!.due, "a night nobody ended");
				missed.push(nights);
			} else if (own?.when === "during") {
				await hearAll();
				await playOwn();
				await hearAll();
			} else {
				await hearAll();
			}
			continue;
		}

		if (plan.step.type === "close") {
			assert.isUndefined(own, "ended without a user's own game");
			if (day.waits) {
				assert.lengthOf(liveClockGames(), 0, "ended with a game still live");
			}
			const dayNumber = Number(day.key.split(":")[1]);
			await act(() => closeClockDay(day.key, conditions));
			assert.strictEqual(g.get("lastDailyCountdownDay")!.day, dayNumber);
			assert.isUndefined(g.get("dayCloseDue"));
			await hearAll();
			await load(MATE);
			assert.strictEqual(g.get("lastDailyCountdownDay")!.day, dayNumber);
			if (nights % 5 === 0) {
				const theirs = await dump(idb.league);
				await load(LEADER);
				assert.deepEqual(differs(await dump(idb.league), theirs), []);
			}
			continue;
		}

		// Nothing to do for now.
		if (turn?.waiting) {
			assert.isDefined(own);
			assert.strictEqual(own!.when, "late");
			assert.lengthOf(day.waits!.tids, 1);
			// Nobody ends it for him, however long: not even asked to.
			await act(() => closeClockDay(day.key, conditions));
			assert.isUndefined(await idb.cache.games.get(own!.gid));
			now += (nights % 3) * 7 * 60_000 + 60_000;
			vi.setSystemTime(now);
			await playOwn();
			await hearAll();
			continue;
		}
		now = Math.min(plan.step.until ?? now + 15_000, now + 60_000);
	}

	await load(LEADER);
	assert.strictEqual(g.get("phase"), PHASE.DRAFT_LOTTERY);
	assert.isAbove(nights, 8);
	assert.isAbove(playIns, 1);
	assert.isAbove(missed.length, 1);
	const champs = (
		await idb.cache.teamSeasons.indexGetAll("teamSeasonsBySeasonTid", [
			[g.get("season")],
			[g.get("season"), "Z"],
		])
	).filter((ts) => ts.playoffRoundsWon === 4);
	assert.lengthOf(champs, 1);
	const leader = await dump(idb.league);
	await load(MATE);
	assert.strictEqual(g.get("phase"), PHASE.DRAFT_LOTTERY);
	assert.deepEqual(differs(leader, await dump(idb.league)), []);
}, 900_000);
