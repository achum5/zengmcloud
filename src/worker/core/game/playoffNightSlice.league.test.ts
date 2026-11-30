import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { game, league, phase, season } from "../index.ts";
import { refreshCalendarDaysNow } from "./refreshCalendarDays.ts";

// A playoff night on the NBA calendar with one game simmed on its own first
// (a game watched live), then the rest. The night isn't over till its last
// game, so the hurt players still to play keep the days they showed going
// into it - the days their Play Through Injuries setting is held against.
// (A league mate's 14-day injury once read 16 after another series' game was
// watched first, and he sat out with his setting at 14.)

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(91);
	(idb as any).league = undefined;
	await createArenaLeague(9613);
	await league.setGameAttributes({ nbaCalendar: true });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await game.play(6, conditions);
	await phase.newPhase(PHASE.PLAYOFFS, conditions);
	await league.setGameAttributes({
		spectator: false,
		userTids: Array.from({ length: g.get("numTeams") }, (_, i) => i),
	});
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

const hurtDays = async () =>
	new Map(
		(await idb.cache.players.indexGetAll("playersByTid", [0, Infinity]))
			.filter((p) => p.injury.gamesRemaining > 0)
			.map((p) => [p.pid, { days: p.injury.daysRemaining, tid: p.tid }]),
	);

test("one game watched first leaves the rest of the night's days alone", async () => {
	let nights = 0;
	let checked = 0;
	for (let i = 0; i < 40 && nights < 4; i++) {
		const today = await season.getSchedule(true);
		assert.isTrue(
			today.every((row) => row.date !== undefined),
			"on the calendar",
		);
		if (today.length < 2) {
			await game.play(1, conditions);
			continue;
		}
		nights += 1;

		// Hurt a few on the teams playing after the first game.
		const [first, ...rest] = today;
		const restTids = new Set(rest.flatMap((row) => [row.homeTid, row.awayTid]));
		for (const p of await idb.cache.players.indexGetAll("playersByTid", [
			0,
			Infinity,
		])) {
			if (restTids.has(p.tid) && p.rosterOrder < 5) {
				p.injury = { type: "Sore Foot", gamesRemaining: 3 + (p.pid % 6) };
				await idb.cache.players.put(p);
			}
		}
		// As the night's draw leaves them.
		await refreshCalendarDaysNow();
		const before = await hurtDays();

		await game.play(1, conditions, first!.gid);
		const after = await hurtDays();
		for (const [pid, was] of before) {
			if (restTids.has(was.tid)) {
				checked += 1;
				assert.strictEqual(after.get(pid)?.days, was.days, `pid ${pid}`);
			}
		}

		// And the rest of the night goes by them.
		const restGids = rest.map((row) => row.gid);
		await game.play(1, conditions);
		for (const played of (await idb.cache.games.getAll()).filter((row) =>
			restGids.includes(row.gid),
		)) {
			for (const t of played.teams) {
				for (const box of t.players as any[]) {
					const was = before.get(box.pid);
					// (Hurt again in it: the days he went in with.)
					const going = box.injury.newThisGame ? box.injuryAtStart : box.injury;
					if (was && going) {
						assert.strictEqual(going.daysRemaining, was.days, `pid ${box.pid}`);
					}
				}
			}
		}
	}
	assert.isAbove(nights, 0);
	assert.isAbove(checked, 0);
}, 600_000);
