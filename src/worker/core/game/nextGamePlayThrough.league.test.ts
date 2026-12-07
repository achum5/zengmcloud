import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { game, league, phase } from "../index.ts";
import { nextGameCalls } from "./nextGamePlayThrough.ts";
import { refreshCalendarDaysNow } from "./refreshCalendarDays.ts";

// What's said of a hurt player's next game (he plays it; the roster's yellow
// badge: he plays through it, still hurt). Said before it - his team off for a few nights, or in the playoffs
// its series off the night drawn up - it has to be what that game then does:
// users' teams by their setting in days, CPU teams by the default.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(57);
	(idb as any).league = undefined;
	await createArenaLeague(9714);
	await league.setGameAttributes({ nbaCalendar: true });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	// Half the league run by users.
	await league.setGameAttributes({
		spectator: false,
		userTids: Array.from({ length: g.get("numTeams") }, (_, i) => i).filter(
			(tid) => tid % 2 === 0,
		),
	});
	for (const t of await idb.cache.teams.getAll()) {
		t.playThroughInjuryDays = [6, 14];
		await idb.cache.teams.put(t);
	}
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

const hurtSome = async (chance: number) => {
	for (const p of await idb.cache.players.indexGetAll("playersByTid", [
		0,
		Infinity,
	])) {
		if (
			p.injury.gamesRemaining === 0 &&
			p.rosterOrder < 8 &&
			Math.random() < chance
		) {
			p.injury = {
				type: "Sore Foot",
				gamesRemaining: 1 + Math.floor(Math.random() * 9),
			};
			await idb.cache.players.put(p);
		}
	}
	await refreshCalendarDaysNow();
};

test("a yellow badge is the next game's call", async () => {
	// pid -> what was said about his team's next game, the night before it.
	const said = new Map<
		number,
		{ tid: number; plays: boolean; playingThrough?: boolean }
	>();
	let checked = 0;
	let played = 0;
	let backByThen = 0;
	let playedThroughCount = 0;
	let nights = 0;

	const ask = async () => {
		const players = await idb.cache.players.indexGetAll("playersByTid", [
			0,
			Infinity,
		]);
		for (const t of await idb.cache.teams.getAll()) {
			const own = players.filter((p) => p.tid === t.tid);
			const calls = await nextGameCalls(t, own);
			for (const p of own) {
				if (p.injury.gamesRemaining > 0) {
					said.set(p.pid, {
						tid: t.tid,
						plays: calls.plays.has(p.pid),
						// (Next game not known yet: whether he's healed by then isn't.)
						playingThrough: calls.nextGameKnown
							? calls.playingThrough.has(p.pid)
							: undefined,
					});
				}
			}
		}
	};

	const check = async (gids: Set<number>) => {
		for (const row of await idb.cache.games.getAll()) {
			if (!gids.has(row.gid)) {
				continue;
			}
			for (const side of row.teams) {
				for (const box of side.players as any[]) {
					const was = said.get(box.pid);
					if (!was) {
						continue;
					}
					said.delete(box.pid);
					assert.strictEqual(was.tid, side.tid);
					// (Hurt in it: he was on the floor.)
					const plays =
						box.injury.gamesRemaining === 0 ||
						!!box.injury.playingThrough ||
						!!box.injury.newThisGame;
					assert.strictEqual(plays, was.plays, `pid ${box.pid} ${row.date}`);
					// Yellow only for a man still hurt that night. (Hurt again in it:
					// the injury he started with.)
					const playedThrough = box.injury.newThisGame
						? (box.injuryAtStart?.gamesRemaining ?? 0) > 0
						: !!box.injury.playingThrough;
					if (was.playingThrough !== undefined) {
						assert.strictEqual(
							playedThrough,
							was.playingThrough,
							`pid ${box.pid} ${row.date} playing through`,
						);
					}
					checked += 1;
					if (plays) {
						played += 1;
						if (was.playingThrough === false) {
							backByThen += 1;
						} else if (was.playingThrough) {
							playedThroughCount += 1;
						}
					}
				}
			}
		}
	};

	const playNights = async (n: number) => {
		for (let i = 0; i < n && g.get("phase") <= PHASE.PLAYOFFS; i++) {
			if (i % 5 === 0) {
				await hurtSome(0.05);
			}
			await ask();
			const before = new Set(
				(await idb.cache.games.getAll()).map((row) => row.gid),
			);
			await game.play(1, conditions);
			nights += 1;
			await check(
				new Set(
					(await idb.cache.games.getAll())
						.map((row) => row.gid)
						.filter((gid) => !before.has(gid)),
				),
			);
		}
	};

	await playNights(12);
	said.clear();
	await phase.newPhase(PHASE.PLAYOFFS, conditions);
	await playNights(40);

	assert.isAbove(nights, 40);
	assert.isAbove(checked, 50);
	// Some of each.
	assert.isAbove(played, 0);
	assert.isAbove(checked - played, 0);
	assert.isAbove(backByThen, 0);
	assert.isAbove(playedThroughCount, 0);
}, 600_000);
