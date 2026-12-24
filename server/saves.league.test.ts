import { assert, test, vi } from "vitest";
import { PHASE } from "../src/common/constants.ts";
import type { OnlineSaves } from "../src/common/onlineLeague.ts";
import { league, phase } from "../src/worker/core/index.ts";
import { g } from "../src/worker/util/index.ts";
import { idb } from "../src/worker/db/index.ts";
import {
	decompressSerialized,
	deserializeChangeset,
} from "../src/worker/core/sync/serialize.ts";
import {
	commitRun,
	openRun,
	stageVersion,
} from "../src/worker/core/sync/v2/applyVersion.ts";
import { deviceIdOf, hashOfKey } from "./key.ts";
import { openCopy, packCopy, play, sharedRows } from "./league.ts";
import {
	allReady,
	conditions,
	differing,
	eachTeamOnceADay,
	lastTold,
	MemoryRoom,
	quietRoom,
	roomJustMade,
	rosterMove,
	runTill,
	runUntilDone,
	server,
	setUp,
	START,
	peopleOn,
	teamKey,
} from "./testRoom.ts";

// THE LEAGUE'S SAVES, and the league taken back to one of them.

setUp();

const DAY = 24 * 60 * 60_000;

const quickPlayoffs = () =>
	league.setGameAttributes({ numGamesPlayoffSeries: [1, 1, 1, 1] });

test("the league is saved every day and as each season ends, for a month or for good", async () => {
	const room = await quietRoom(undefined, async () => {
		await quickPlayoffs();
		await phase.newPhase(PHASE.PLAYOFFS, conditions);
	});
	await server(room).wake();
	assert.deepEqual(
		room.list.saves.map(({ text, kept }) => ({ text, kept })),
		[{ text: "2026 playoffs, play-in", kept: true }],
	);
	// Nothing new, nothing saved.
	await runTill(room, START + 2 * DAY);
	assert.equal(room.list.saves.length, 1);

	room.call("playMenu", "day");
	await runTill(room, START + 4 * DAY);
	assert.equal(room.list.saves.length, 2);
	const [, daily] = room.list.saves;
	assert.equal(new Date(daily!.at).toISOString().slice(11, 16), "10:00");
	assert.isUndefined(daily!.kept);
	assert.equal(
		await openCopy(room.files.get(daily!.id)!),
		room.versions.length,
	);

	room.call("playMenu", "throughPlayoffs");
	await runUntilDone(room);
	const ended = room.list.saves.at(-1)!;
	assert.equal(ended.text, "end of the 2026 season");
	assert(ended.kept);
	assert.equal(room.list.saves.length, 3);

	// (A daily one goes when there's a new one, a month later.)
	vi.setSystemTime(START + 40 * DAY);
	await server(room).wake();
	assert.equal(room.list.saves.length, 3);
	room.move(0, "main.updateSimAtTip", false);
	await server(room).wake();
	vi.setSystemTime(START + 41 * DAY);
	await server(room).wake();
	assert.deepEqual(
		room.list.saves.map(({ kept }) => kept),
		[true, true, undefined],
	);
	assert.deepEqual(
		[...room.files.keys()],
		room.list.saves.map(({ id }) => id),
	);
	await openCopy(room.files.get(ended.id)!);
	assert.equal(g.get("phase"), PHASE.DRAFT_LOTTERY);
}, 120_000);

// The league as a device that was away has it, back at a version and with all
// that came since written in one go.
const caughtUp = async (
	room: MemoryRoom,
	{ version, packed }: { version: number; packed: Uint8Array },
) => {
	await openCopy(packed);
	const run = await openRun();
	for (const [i, { action, serialized }] of room.versions.entries()) {
		if (i >= version) {
			await stageVersion(run, {
				version: i + 1,
				authorId: "server",
				at: 0,
				action,
				changeset: deserializeChangeset(await decompressSerialized(serialized)),
			});
		}
	}
	await commitRun(run);
	return sharedRows();
};

test("a rewind takes every copy back, and another one undoes it", async () => {
	const room = await quietRoom(10, quickPlayoffs);
	const host = server(room);
	await host.wake();
	const [start] = room.list.saves;
	room.call("playMenu", "week");
	const theirs = room.move(4, "main.releasePlayer", rosterMove(4));
	await runUntilDone(room);
	assert(room.answer(theirs).ok);
	vi.setSystemTime(START + DAY);
	await host.wake();
	const [, saved] = room.list.saves;
	assert.match(saved!.text, /^2026 regular season, day \d+$/);
	const then = await sharedRows();
	const packed = { version: room.versions.length, packed: await packCopy(0) };

	// A season's worth of all kinds of things later.
	room.call("playMenu", "untilPlayoffs");
	await runUntilDone(room);
	room.call("playMenu", "throughPlayoffs");
	await runUntilDone(room);
	const champions = await sharedRows();
	const { gm3: _late, ...others } = allReady(5);
	room.ready = others;
	room.boards = { team3: { tid: 3, pids: [1], name: "", day: 1 } as any };

	Object.assign(room.host.people!.list[8]!, { level: "coCommissioner" });
	const back = room.send({
		name: "rewind",
		param: { to: saved!.id },
		key: teamKey(7),
	});
	await host.wake();
	assert.isUndefined(room.why(back));
	assert.deepEqual(await sharedRows(), then);
	assert.equal(await differing(room, then), 0);
	assert.deepEqual(await caughtUp(room, packed), then);
	assert(Object.values(room.ready).every((entry) => entry === null));
	assert.isNull(room.boards.team3);
	assert.equal(room.cleared.at(-1), Infinity);
	const { rewound } = lastTold(room);
	assert.equal(rewound!.by, `GM 7 (${g.get("teamInfoCache")[7]!.abbrev})`);
	assert.equal(rewound!.to.text, saved!.text);
	const [first] = room.list.rewinds;
	const before = room.list.saves.find(({ id }) => id === first!.undo)!;
	assert.equal(before.text, "end of the 2026 season");
	assert(before.kept);

	// (Already there; and one that isn't one.)
	const again = room.ask("rewind", { to: saved!.id });
	const none = room.ask("rewind", { to: "room/12345" });
	await host.wake();
	assert.equal(room.why(again), "The league is already there.");
	assert.equal(room.why(none), "There's no such save.");

	// Its games are played again: by a server that has only just started.
	const day = room.call("playMenu", "day");
	await runUntilDone(room);
	assert.isUndefined(room.why(day));
	await eachTeamOnceADay();
	assert.equal(await differing(room, await sharedRows()), 0);

	const undo = room.ask("rewind", { to: first!.undo });
	await server(room).wake();
	assert.isUndefined(room.why(undo));
	assert.deepEqual(await sharedRows(), champions);
	assert.equal(await differing(room, champions), 0);
	assert.equal(room.list.rewinds.length, 2);
	assert.equal(room.list.rewinds[1]!.by, "Boss");
	assert.match(lastTold(room).rewound!.to.text, /end of/);

	// And to the very start.
	room.ask("rewind", { to: start!.id });
	await server(room).wake();
	const mine = await sharedRows();
	assert.equal(await differing(room, mine), 0);
	await openCopy(room.files.get(start!.id)!);
	assert.deepEqual(await sharedRows(), mine);
}, 240_000);

test("a rewind isn't a GM's or a mod's to ask for, and comes once whatever goes down", async () => {
	const room = await quietRoom();
	await server(room).wake();
	const [start] = room.list.saves;
	room.call("playMenu", "day");
	await server(room).wake();
	const played = room.versions.length;
	const refused = [
		room.send({ name: "rewind", param: { to: start!.id }, key: teamKey(2) }),
		room.send({ name: "rewind", param: { to: start!.id } }),
		room.send({ name: "rewind", param: { to: start!.id }, key: "a guess" }),
	];
	Object.assign(room.host.people!.list[3]!, { level: "mod" });
	await server(room).wake();
	for (const id of refused) {
		assert.equal(room.why(id), "Only a commissioner can do that.");
	}
	assert.equal(room.versions.length, played);
	assert.equal(room.list.rewinds.length, 0);

	let downs = 0;
	room.trouble = ({ action }) => {
		if (action === "server.rewind") {
			downs += 1;
			return downs === 1 ? "before" : downs === 2 ? "after" : undefined;
		}
		return undefined;
	};
	const back = room.ask("rewind", { to: start!.id });
	const { failed } = await runUntilDone(room);
	assert.equal(failed, 2);
	assert(room.answer(back).ok);
	assert.equal(room.list.rewinds.length, 1);
	assert.equal(room.list.saves.length, 2);
	assert.equal(await differing(room, await sharedRows()), 0);
}, 120_000);

test("a rewind ends a long sim, and leaves whose team is whose as it is", async () => {
	const room = await quietRoom(undefined, async () => {
		await league.setGameAttributes({ userTids: [0, 1, 2] });
	});
	room.host.people = peopleOn([0, 1, 2]);
	room.members.set("new", "New");
	const give = (tid: number, uid: string) =>
		room.ask("give", { to: { id: deviceIdOf(uid) }, team: { tid } });
	await server(room).wake();
	const [start] = room.list.saves;
	give(11, "new");
	room.move(1, "main.releasePlayer", rosterMove(1));
	await server(room).wake();
	assert.deepEqual(g.get("userTids"), [0, 1, 2, 11]);

	room.call("playMenu", "month");
	let sims = 0;
	let back: string | undefined;
	room.trouble = ({ action }) => {
		sims += action === "server.sim" ? 1 : 0;
		if (sims === 2) {
			back ??= room.ask("rewind", { to: start!.id });
		}
		return undefined;
	};
	await runUntilDone(room);
	assert(room.answer(back!).ok);
	assert.isAtMost(sims, 3);
	assert.isUndefined(room.host.sim);
	assert.deepEqual(g.get("userTids"), [0, 1, 2, 11]);
	assert.equal(room.shown!.teams[11]!.name, "New");
	assert.equal(await differing(room, await sharedRows()), 0);
	// (Theirs still, and their players back.)
	const again = room.move(1, "main.releasePlayer", rosterMove(1));
	await server(room).wake();
	assert.isUndefined(room.why(again));
}, 120_000);

test("a team and a setting there weren't yet are gone after a rewind", async () => {
	const room = await quietRoom(5);
	await server(room).wake();
	const [start] = room.list.saves;
	const then = await sharedRows();
	// (As an expansion draft leaves it, and the league settings.)
	const { payloads } = await play(async () => {
		const t = structuredClone((await idb.cache.teams.get(29))!);
		await idb.cache.teams.put({ ...t, tid: 30, abbrev: "NEW" });
		await league.setGameAttributes({
			goatFormula: "pts",
			teamInfoCache: [
				...g.get("teamInfoCache"),
				{ ...g.get("teamInfoCache")[29]!, abbrev: "NEW" },
			],
		});
	});
	for (const serialized of payloads) {
		room.versions.push({ action: "main.addTeam", serialized });
	}
	room.members.set("new", "New");
	const take = room.ask("give", {
		to: { id: deviceIdOf("new") },
		team: { tid: 30 },
	});
	const back = room.ask("rewind", { to: start!.id });
	await server(room).wake();
	assert.isUndefined(room.why(take));
	assert(room.answer(back).ok);
	assert.equal(room.list.rewinds[0]!.by, "Boss");
	assert.isUndefined(room.shown!.teams[30]);
	assert.equal(room.shown!.people.length, 31);
	const now = await sharedRows();
	assert.equal(await differing(room, now), 0);
	assert.equal(g.get("teamInfoCache").length, 30);
	assert.isUndefined(g.get("goatFormula"));
	// (The settings are still there, with nothing in them.)
	for (const key of ["goatFormula", "teamInfoCache"]) {
		assert.equal(now.get(`gameAttributes "${key}"`), `{"key":"${key}"}`);
		now.delete(`gameAttributes "${key}"`);
		then.delete(`gameAttributes "${key}"`);
	}
	assert.deepEqual(now, then);
});

test("the real clock goes on with the next day after a rewind", async () => {
	const room = new MemoryRoom();
	await runTill(room, START + 2.6 * 60 * 60_000);
	const [start] = room.list.saves;
	const back = room.ask("rewind", { to: start!.id });
	const versions = room.versions.length;
	await server(room).wake();
	assert(room.answer(back).ok);
	const rewoundAt = room.versions.length;
	assert(rewoundAt > versions);
	assert.equal(await eachTeamOnceADay(), 0);
	const next = START + 3 * 60 * 60_000;
	await runTill(room, next - 1000);
	assert.equal(room.versions.length, rewoundAt);
	await runTill(room, next + 60 * 60_000);
	assert(room.versions.length > rewoundAt);
	assert.equal(await differing(room, await sharedRows()), 0);
	assert.isAbove(await eachTeamOnceADay(), 0);
}, 120_000);

test("the saves of a league that ended go on with it when it's online again", async () => {
	const room = await roomJustMade();
	const old: OnlineSaves = {
		saves: [{ id: "before/7", at: 1, text: "2025 draft", kept: true }],
		rewinds: [],
	};
	room.ended.set("before", old);
	const key = hashOfKey("the key");
	await server(room).begin(
		key,
		0,
		{ name: "Boss", key, uid: "boss" },
		"before",
	);
	assert.equal(room.ended.size, 0);
	await server(room).wake();
	assert.equal(room.list.saves.length, 2);
	assert.deepEqual(room.list.saves[0], old.saves[0]);
	assert.match(room.list.saves[1]!.id, /^room\//);
});

test("a save that can't be made doesn't hold the league up", async () => {
	const room = await quietRoom();
	room.putSave = async () => {
		throw new Error("No room");
	};
	const day = room.call("playMenu", "day");
	const host = server(room);
	await host.wake();
	assert(room.answer(day).ok);
	assert.equal(room.list.saves.length, 0);
	delete (room as any).putSave;
	vi.setSystemTime(Date.now() + 11 * 60_000);
	await host.wake();
	assert.equal(room.list.saves.length, 1);
	assert(room.host.saved);
});
