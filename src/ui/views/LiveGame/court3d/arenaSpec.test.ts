import { assert, describe, test } from "vitest";
import teamInfos from "../../../../common/teamInfos.ts";
import { arenaSpecFor } from "./arenaSpec.ts";
import { arenaBowlKey, DEFAULT_ARENA } from "./bowlData.ts";
import { linear } from "./bowlGl.ts";

describe("arenaSpecFor", () => {
	test("Minnesota's midcourt seats are gold only for its college home", () => {
		const home = { sid: 3, abbrev: "MIN" };
		const key = arenaBowlKey(home, 2026, { sid: home.sid, seats: 14625 });
		const { stands } = arenaSpecFor(home, key);
		assert.strictEqual(stands.seat, "#7a0019");
		assert.strictEqual(stands.trim, "#7a0019");
		assert.strictEqual(stands.seatDark, "#ffcc33");
		for (const other of [
			arenaSpecFor({ ...home, neutral: true }, key),
			arenaSpecFor({ ...home, abbrev: "OTH" }, key),
			arenaSpecFor(home, "knight"),
			arenaSpecFor({ abbrev: "MIN" }, "minnesota"),
		]) {
			assert.notStrictEqual(other.stands.seatDark, stands.seatDark);
		}
	});

	// (A color the card could not read came out as solid white seats, all
	// round the building, for every team whose seats are a shade of its own.)
	test("every team's seats and chairs are colors the card can read", () => {
		const kinds = new Set<string>();
		for (const [abbrev, t] of Object.entries(teamInfos)) {
			const { stands, courtside } = arenaSpecFor({ abbrev, ...t });
			for (const color of [stands.seat, courtside.chair]) {
				kinds.add(color.slice(0, 1));
				for (const v of linear(color)) {
					assert.isTrue(v >= 0 && v <= 1, `${abbrev} ${color}`);
				}
			}
			// (And none a sheet of white all round the building.)
			assert.isBelow(Math.min(...linear(stands.seat)), 0.25, abbrev);
		}
		// (Both ways a color is written are among them.)
		assert.deepEqual([...kinds].sort(), ["#", "r"]);
		assert.deepEqual(linear("rgb(21, 48, 134)"), linear("#153086"));
		assert.isAbove(linear("rgb(21, 48, 134)")[2], 0.2);
	});

	test("a building's own seats only for the seasons its team is in it", () => {
		const clippers = { abbrev: "LAC", region: "Los Angeles" };
		const at = (season: number) =>
			arenaSpecFor(clippers, arenaBowlKey(clippers, season)).stands.seat;
		// (Two buildings of its own: each season's.)
		assert.strictEqual(at(2025), arenaSpecFor(clippers).stands.seat);
		assert.notStrictEqual(at(2025), at(2024));
		assert.strictEqual(
			at(2024),
			arenaSpecFor({ abbrev: "LAL", region: "Los Angeles" }).stands.seat,
		);
		// (In neither: the made-up one's.)
		assert.notStrictEqual(
			arenaSpecFor(clippers, DEFAULT_ARENA).stands.seat,
			at(2025),
		);
	});
});
