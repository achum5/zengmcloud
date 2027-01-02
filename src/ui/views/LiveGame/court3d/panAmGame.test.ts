import { expect, test } from "vitest";
import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";
import { withShotsAt } from "../../../../common/shotSpots.ts";
import { simRealGame } from "../../../../worker/core/GameSim.basketball/realGameForTests.ts";
import { COLLEGE_RULES } from "../../../../worker/core/collegeLevel/rules.ts";
import { COLLEGE_SIM_OPTIONS } from "../../../../worker/core/collegeLevel/simGame.ts";
import { gameBowlKey, gameVenueName, homeLeftOf } from "./neutralSite.ts";
import { partsOf } from "./parts.ts";
import { playedPart } from "./testGame.ts";

test("Pan Am opens a simulated college game with the home bench on the left", async () => {
	const home = {
		sid: BUILT_IN_ABBREVS.indexOf("LCR"),
		region: "New Mexico State",
		abbrev: "LCR",
	};
	const season = 2026;
	const gid = season * 100000 + 11;
	const { events, players } = await simRealGame(11, {
		rules: COLLEGE_RULES,
		options: COLLEGE_SIM_OPTIONS,
		inOrder: true,
	});
	const input = {
		events: withShotsAt(events),
		players,
		gid,
		season,
		step: true,
		...homeLeftOf(home, { season }),
	};
	expect(gameBowlKey(home, season, undefined)).toBe("college4");
	expect(gameVenueName(home, season, undefined)?.name).toBe("Pan American Center");
	expect(input.homeLeft).toBe(true);
	expect(events.at(-1)?.type).toBe("gameOver");
	expect(events).toContainEqual(expect.objectContaining({ type: "period", period: 2, clock: 1200, shotClock: 30 }));
	const first = partsOf(input.events)[0]!;
	const timeline = playedPart({ ...input, oneEnd: true }, first, false);
	expect(timeline.beats.length).toBeGreaterThan(0);
	expect(timeline.staffChairs).toBeGreaterThan(0);
}, 120000);
