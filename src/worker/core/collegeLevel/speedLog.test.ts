import { assert, beforeEach, test, vi } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	beginPlay,
	endPlay,
	getSpeedLog,
	noteCollege,
	noteProDay,
	setSpeedLog,
} from "./speedLog.ts";

// The college speed log runs by itself in a league with its college level
// on (Copy log on the Speed Log page), and tells even the first sim after a reload,
// before the saved log has been read.

const meta: Record<string, unknown> = {};

beforeEach(() => {
	resetG();
	idb.meta = {
		get: async (_store: string, key: string) => meta[key],
		put: async (_store: string, value: unknown, key: string) => {
			meta[key] = value;
		},
	} as any;
});

const sim = (days: number, collegeGames: number) => {
	beginPlay();
	for (let i = 0; i < days; i++) {
		noteProDay();
	}
	if (collegeGames > 0) {
		noteCollege(500, collegeGames, 2);
	}
	endPlay(PHASE.REGULAR_SEASON);
};

test("no line while college is off and the log wasn't started", async () => {
	g.setWithoutSavingToDB("collegeLevel", false);
	sim(3, 0);
	await new Promise((resolve) => setTimeout(resolve, 10));
	assert.strictEqual((await getSpeedLog()).lines.length, 0);
});

test("always on with college: the first sim, its days and its college games", async () => {
	g.setWithoutSavingToDB("collegeLevel", true);
	sim(3, 100);
	await vi.waitFor(async () => {
		assert.isAbove((await getSpeedLog()).lines.length, 1);
	});
	const { on, lines } = await getSpeedLog();
	assert.isTrue(on);
	assert.include(lines[0]!, "Device:");
	assert.include(lines[0]!, "college level on");
	assert.match(lines[1]!, /Sim 2016 regular season: \d+\.\d s, 3 days/);
	assert.include(lines[1]!, "college 0.5 s for 100 games over 2 nights");

	// Cleared: starts again with who is talking.
	const cleared = await setSpeedLog(false, true);
	assert.isTrue(cleared.on);
	assert.include(cleared.lines[0]!, "Device:");
	assert.include(cleared.lines[1]!, "Log started");
});
