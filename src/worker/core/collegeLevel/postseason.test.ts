import { sidOfTid } from "../../../common/college.ts";
import { assert, test } from "vitest";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { makeSchools } from "./setup.ts";
import { bracketOrder, makeEvents } from "./postseason.ts";
import {
	EVENT_FIRST_DAY,
	EVENT_LAST_DAY,
	makeCollegeSchedule,
	NUM_GAMES,
} from "./schedule.ts";

test("bracket order: 1 v last, and the top two seeds meet only in the final", () => {
	assert.deepEqual(bracketOrder(4), [1, 4, 2, 3]);
	assert.deepEqual(bracketOrder(8), [1, 8, 4, 5, 2, 7, 3, 6]);
	const order16 = bracketOrder(16);
	assert.isBelow(order16.indexOf(1), 8);
	assert.isAtLeast(order16.indexOf(2), 8);
});

test("early-season events: 4 or 8 teams, nobody in two, no conference mates", () => {
	resetG();
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	const { state, eventGames } = makeEvents(schools, 2026);
	assert.isAbove(state.brackets.length, 20);
	const seen = new Set<number>();
	const cidOf = new Map(schools.map((s) => [s.sid, s.cid]));
	for (const bracket of state.brackets) {
		const sids = bracket.rounds[0]!.flatMap((game) =>
			game.slots.map((slot) => slot.sid!),
		);
		assert.include([4, 8], sids.length);
		// Everyone plays every day: 2 or 3 games.
		assert.strictEqual(bracket.rounds.length, Math.log2(sids.length));
		for (const round of bracket.rounds) {
			assert.strictEqual(round.length, sids.length / 2);
			for (const game of round) {
				assert.isAtLeast(game.day, EVENT_FIRST_DAY);
				assert.isAtMost(game.day, EVENT_LAST_DAY);
			}
		}
		for (const sid of sids) {
			assert.isFalse(seen.has(sid));
			seen.add(sid);
			assert.strictEqual(eventGames.get(sid), bracket.rounds.length);
		}
		assert.strictEqual(
			new Set(sids.map((sid) => cidOf.get(sid))).size,
			sids.length,
		);
	}

	// The rest of the schedule makes up a full season, and leaves Feast Week
	// to the events.
	const schedule = makeCollegeSchedule(schools, 0, eventGames);
	const games = new Map<number, number>();
	for (const game of schedule) {
		for (const sid of [game.homeTid, game.awayTid].map(sidOfTid)) {
			games.set(sid, (games.get(sid) ?? 0) + 1);
		}
		assert.isFalse(game.day >= EVENT_FIRST_DAY && game.day <= EVENT_LAST_DAY);
	}
	let full = 0;
	for (const s of schools) {
		if ((games.get(s.sid) ?? 0) + (eventGames.get(s.sid) ?? 0) === NUM_GAMES) {
			full += 1;
		}
	}
	assert.isAbove(full / schools.length, 0.97);
});
