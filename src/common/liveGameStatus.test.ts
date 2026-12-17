import { assert, test } from "vitest";
import { schoolInfoCacheOf, teamInfoByTid } from "./college.ts";
import type { MpLiveGame } from "./types.ts";
import { statusLines } from "./liveGameStatus.ts";

const live = (q: string, clock: string): MpLiveGame => ({
	gid: 1,
	byName: "Alex",
	label: "",
	startedAt: 0,
	tids: [100003, 100007],
	score: { pts: [40, 38], q, clock },
	paused: false,
	gameOver: false,
	watching: false,
});

test("a college game's break after the first half is Half, as a pro game's after Q2", () => {
	assert.deepStrictEqual(statusLines(live("Q2", "0:00")), ["Half"]);
	assert.deepStrictEqual(statusLines(live("H1", "0:00")), ["Half"]);
	assert.deepStrictEqual(statusLines(live("Q3", "0.0")), ["End Q3"]);
	assert.deepStrictEqual(statusLines(live("H2", "0:00")), ["End H2"]);
	assert.deepStrictEqual(statusLines(live("OT", "0:00")), ["End OT"]);
	assert.deepStrictEqual(statusLines(live("H1", "18:38")), ["H1", "18:38"]);
});

test("a school's tid finds its name and logo, as a pro team's does", () => {
	const schoolInfoCache = schoolInfoCacheOf([
		// Its own logo (School Info's).
		{
			sid: 3,
			abbrev: "DUKE",
			region: "Duke",
			name: "Blue Devils",
			cid: 1,
			imgURL: "https://example.com/duke.png",
		},
		// None: a built-in school's letter mark.
		{ sid: 0, abbrev: "CHE", region: "Chestnut Hill", name: "Eagles", cid: 0 },
	]);
	const teamInfoCache = [
		{
			abbrev: "ATL",
			region: "Atlanta",
			name: "Hawks",
			imgURL: "/img/logos-primary/ATL.svg",
			imgURLSmall: undefined,
			disabled: undefined,
		},
	];
	const caches = { schoolInfoCache, teamInfoCache };
	assert.strictEqual(teamInfoByTid(0, caches)?.abbrev, "ATL");
	assert.strictEqual(teamInfoByTid(100003, caches)?.abbrev, "DUKE");
	assert.strictEqual(
		teamInfoByTid(100003, caches)?.imgURL,
		"https://example.com/duke.png",
	);
	assert.strictEqual(
		teamInfoByTid(100000, caches)?.imgURL,
		"/img/college/CHE.svg",
	);
	assert.strictEqual(teamInfoByTid(100001, caches), undefined);
});
