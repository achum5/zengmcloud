import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { schoolTid } from "../../../common/college.ts";
import type { Player } from "../../../common/types.ts";
import {
	freshSchoolSeason,
	putSchoolSeason,
} from "../../../test/college/schoolSeasons.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { STORES } from "../../db/Cache.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { numberSchoolRosters, placeCollegePlayer } from "./players.ts";
import {
	checkSchoolJerseyRetirement,
	collegeHonors,
	honorBar,
	honorPoints,
} from "./retiredJerseys.ts";

// CPU schools retire numbers by college rules (retiredJerseys.ts): a great
// career at the school, or a pro Hall of Famer who played there; never for
// a good-not-great one, a one-season star (till the pros make him a
// legend), or at a school a coach here runs. A retired number is never worn
// there again.

const SEASON = 2030;

const IDB_GLOBALS = [
	"IDBCursor",
	"IDBCursorWithValue",
	"IDBDatabase",
	"IDBIndex",
	"IDBKeyRange",
	"IDBObjectStore",
	"IDBOpenDBRequest",
	"IDBRequest",
	"IDBTransaction",
] as const;
const previousGlobals = new Map<string, unknown>();

beforeAll(async () => {
	for (const name of [...IDB_GLOBALS, "indexedDB"]) {
		previousGlobals.set(name, (globalThis as any)[name]);
	}
	for (const name of IDB_GLOBALS) {
		(globalThis as any)[name] = fakeIndexedDB[name];
	}
	globalThis.indexedDB = new fakeIndexedDB.IDBFactory();
	resetG();
	idb.league = await connectLeague(1);
});

afterAll(() => {
	idb.league.close();
	// @ts-expect-error
	idb.league = undefined;
	for (const [name, value] of previousGlobals) {
		if (value === undefined) {
			delete (globalThis as any)[name];
		} else {
			(globalThis as any)[name] = value;
		}
	}
});

const school = (sid: number) => ({
	sid,
	cid: 0,
	region: `Region${sid}`,
	name: `Name${sid}`,
	abbrev: `S${sid}`,
	colors: ["#000000", "#ffffff", "#000000"] as [string, string, string],
	state: "NY",
	prestige: 50,
	facilities: 50,
	pop: 1.5,
	stadiumCapacity: 10000,
});

beforeEach(async () => {
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("startingSeason", SEASON - 7);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("aiJerseyRetirement", true);
	g.setWithoutSavingToDB("schoolInfoCache", [0, 1].map(school) as any);
	g.setWithoutSavingToDB("collegeConfs", [
		{ cid: 0, name: "East Conference", abbrev: "E", tier: 1 },
	] as any);
	await resetCache({});
	for (const sid of [0, 1]) {
		await idb.cache.schools.put(school(sid));
	}
});

let nextPid = 1;

// A player whose college career was `seasons` seasons at school 0, each
// worth `value` ((WS + EWA) / 2), in #23, ending this season; his awards
// as [offset from his first season, type].
const career = async ({
	seasons,
	value,
	awards = [],
	min = 900,
}: {
	seasons: number;
	value: number;
	awards?: [number, string][];
	min?: number;
}) => {
	const p = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
		firstName: "A",
		lastName: `B${nextPid}`,
	} as any) as Player;
	p.pid = nextPid++;
	const first = SEASON - seasons + 1;
	p.school = { sid: 0, year0: first } as any;
	p.stats = Array.from({ length: seasons }, (_, i) => ({
		tid: schoolTid(0),
		season: first + i,
		playoffs: false,
		gp: 30,
		min,
		ows: value / 2,
		dws: value / 2,
		ewa: value,
		jerseyNumber: "23",
	})) as any;
	p.awards = awards.map(([offset, type]) => ({ season: first + offset, type }));
	await idb.cache.players.put(p);
	return p;
};

const retiredAt = async (sid: number) =>
	(await idb.cache.teams.get(schoolTid(sid)))?.retiredJerseyNumbers ?? [];

test("a four-year star with two conference Player of the Year awards: his school retires his number, with the news", async () => {
	const p = await career({
		seasons: 4,
		value: 6,
		awards: [
			[2, "E Player of the Year"],
			[3, "E Player of the Year"],
			[3, "Second Team All-America"],
		],
	});
	const [h] = await collegeHonors(p);
	assert.strictEqual(h!.cpoy, 2);
	assert.strictEqual(h!.aa2, 1);
	assert.strictEqual(h!.number, "23");
	assert.isAbove(honorPoints(h!), honorBar(50));

	await checkSchoolJerseyRetirement(p);
	const retired = await retiredAt(0);
	assert.strictEqual(retired.length, 1);
	assert.strictEqual(retired[0]!.pid, p.pid);
	assert.strictEqual(retired[0]!.number, "23");
	const events = await idb.cache.events.getAll();
	assert.isTrue(
		events.some(
			(e) => e.type === "retiredJersey" && e.tids?.[0] === schoolTid(0),
		),
	);

	// Once: checked again (as a graduate leaving, or a pro retiring), no
	// second row.
	await checkSchoolJerseyRetirement(p);
	assert.strictEqual((await retiredAt(0)).length, 1);
});

test("a good four-year starter isn't enough, nor a one-season national Player of the Year - till he's a pro Hall of Famer", async () => {
	const starter = await career({ seasons: 4, value: 5 });
	await checkSchoolJerseyRetirement(starter);

	const oneAndDone = await career({
		seasons: 1,
		value: 10,
		awards: [
			[0, "College Player of the Year"],
			[0, "First Team All-America"],
		],
	});
	await checkSchoolJerseyRetirement(oneAndDone);
	assert.strictEqual((await retiredAt(0)).length, 0);

	// He retires from the pros a Hall of Famer: his school honors him.
	oneAndDone.hof = 1;
	await checkSchoolJerseyRetirement(oneAndDone);
	const retired = await retiredAt(0);
	assert.deepEqual(
		retired.map((row) => row.pid),
		[oneAndDone.pid],
	);
});

test("a national title as a starter counts, a bench player's doesn't", async () => {
	await putSchoolSeason({
		...freshSchoolSeason(SEASON, 0, 0, 50),
		playoffRoundsWon: 6,
	} as any);
	const starter = await career({ seasons: 2, value: 6 });
	const bench = await career({ seasons: 2, value: 6, min: 300 });
	assert.strictEqual((await collegeHonors(starter))[0]!.title, 1);
	assert.strictEqual((await collegeHonors(bench))[0]!.title, 0);
});

test("a school a coach here runs retires its own; the setting off, none do", async () => {
	const awards: [number, string][] = [
		[0, "College Player of the Year"],
		[1, "College Player of the Year"],
		[1, "First Team All-America"],
	];
	g.setWithoutSavingToDB("collegeUserSids", [0]);
	await checkSchoolJerseyRetirement(
		await career({ seasons: 2, value: 8, awards }),
	);
	g.setWithoutSavingToDB("collegeUserSids", []);
	g.setWithoutSavingToDB("aiJerseyRetirement", false);
	await checkSchoolJerseyRetirement(
		await career({ seasons: 2, value: 8, awards }),
	);
	assert.strictEqual((await retiredAt(0)).length, 0);
});

test("the pros' check leaves school lines to the college rules (no school retirement off the pro bar)", async () => {
	const p = await career({ seasons: 4, value: 5 });
	await player.checkJerseyNumberRetirement(p);
	assert.strictEqual((await retiredAt(0)).length, 0);
});

test("nobody at the school wears a retired number again", async () => {
	const t = (await idb.cache.teams.get(schoolTid(0)))!;
	t.retiredJerseyNumbers = [
		{ number: "23", seasonRetired: SEASON, seasonTeamInfo: SEASON, text: "" },
	];
	await idb.cache.teams.put(t);
	const p = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
		firstName: "A",
		lastName: "C",
	} as any) as Player;
	p.pid = 999;
	p.ratings.at(-1)!.season = SEASON;
	p.school = { sid: 0, year0: SEASON - 1 } as any;
	placeCollegePlayer(p, SEASON);
	p.jerseyNumber = "23";
	await idb.cache.players.put(p);
	await numberSchoolRosters();
	const after = (await idb.cache.players.get(999))!;
	assert.isString(after.jerseyNumber);
	assert.notStrictEqual(after.jerseyNumber, "23");
});

test("a transfer is honored by one school, the one where he did the most", async () => {
	const p = await career({ seasons: 2, value: 4 });
	// Then two seasons at school 1, a star there.
	for (const season of [SEASON + 1, SEASON + 2]) {
		p.stats.push({
			...p.stats[0]!,
			tid: schoolTid(1),
			season,
			ows: 5,
			dws: 5,
			ewa: 10,
			jerseyNumber: "4",
		} as any);
	}
	p.awards = [
		{ season: SEASON + 1, type: "E Player of the Year" },
		{ season: SEASON + 2, type: "E Player of the Year" },
		{ season: SEASON + 2, type: "First Team All-America" },
	];
	p.hof = 1;
	await checkSchoolJerseyRetirement(p);
	assert.strictEqual((await retiredAt(0)).length, 0);
	assert.deepEqual(
		(await retiredAt(1)).map((row) => row.number),
		["4"],
	);
});
