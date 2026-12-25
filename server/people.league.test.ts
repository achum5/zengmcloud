import { assert, test, vi } from "vitest";
import type { Part } from "../src/common/leaguePeople.ts";
import { idb } from "../src/worker/db/index.ts";
import { g } from "../src/worker/util/index.ts";
import {
	decompressSerialized,
	deserializeChangeset,
} from "../src/worker/core/sync/serialize.ts";
import { deviceIdOf, hashOfKey } from "./key.ts";
import type { LeagueHost } from "./host.ts";
import { sharedRows } from "./league.ts";
import { shownPeople } from "./people.ts";
import {
	differing,
	peopleOn,
	quietRoom,
	rosterMove,
	server,
	setUp,
	teamKey,
	type MemoryRoom,
} from "./testRoom.ts";

// WHO IS WHO, as the server has it: what each of them may do, and how somebody
// comes to be one of them.

setUp();

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
const OWNER_KEY = "h4m6n8rt";

// A device in the room: its uid, and the key it has made itself.
const phone = (uid: string) => ({ uid, key: hashOfKey(`${uid}'s key`) });
type Device = { uid?: string; key?: string };

const start = async (tids = [1, 2, 3]) => {
	const room = await quietRoom(20);
	room.host.people = peopleOn(tids);
	const host = server(room);
	host.ownerKey = OWNER_KEY;
	await host.wake();
	const boss: Device = { uid: "boss", key: hashOfKey("boss's key") };
	const { list } = room.host.people;
	list[0]!.devices = [{ uid: "boss", key: hashOfKey(boss.key!) }];
	room.shown = shownPeople(room.host.people);
	return { room, host, boss };
};

const asks = async (
	room: MemoryRoom,
	host: LeagueHost,
	{ uid, key }: Device,
	name: string,
	param?: unknown,
) => {
	const id = room.send({ name, param, uid, key });
	await host.wake();
	const answer = room.answer(id);
	return {
		why: answer.ok ? undefined : answer.why,
		value:
			answer.ok && answer.value !== undefined
				? (deserializeChangeset(
						await decompressSerialized(answer.value),
					) as any)
				: undefined,
	};
};
const called = (room: MemoryRoom, name: string) =>
	room.shown!.people.find((person) => person.name === name);
const joins = (room: MemoryRoom, uid: string, name: string) => {
	room.members.set(uid, name);
	return { ...phone(uid), shows: deviceIdOf(uid) };
};
const presses = (
	room: MemoryRoom,
	{ uid, key }: Device,
	tid: number,
	label: string,
	param?: unknown,
) => {
	const id = room.move(tid, label, param);
	Object.assign(room.orders.get(id)!, { uid, key });
	return id;
};
const makesMove = (room: MemoryRoom, tid: number, from: Device) =>
	presses(room, from, tid, "main.releasePlayer", rosterMove(tid));
const NO = "You can't do that.";

test("nobody who joins has a part till somebody gives them one, by their own ID", async () => {
	const { room, host, boss } = await start();
	const bob = joins(room, "bob", "Bob");
	const fake = joins(room, "fake", "Bob");
	assert.notEqual(bob.shows, fake.shows);
	assert.match(bob.shows, /^[2-9A-HJKMNP-Z]{5}$/);
	for (const [name, param] of [
		["hello", { name: "Bob" }],
		["give", { to: { id: bob.shows }, team: { tid: 5 } }],
		["makePassword", { team: { tid: 5 } }],
		["makePassword", { device: true }],
		["dropPassword", { id: "x" }],
		["signOut", undefined],
	] as const) {
		const { why } = await asks(room, host, bob, name, param);
		assert.match(why!, /^(You're a viewer in this league\.|You can't do that)/);
	}
	const none = await asks(room, host, bob, "takeTeam", { tid: 5, name: "Bob" });
	assert.match(none.why!, /^Reload/);

	const give = (param: unknown) => asks(room, host, boss, "give", param);
	assert.match(
		(await give({ to: { id: "22222" }, team: { tid: 5 } })).why!,
		/^Nobody in this league has that ID/,
	);
	// (Typed as somebody may type it.)
	const typed = ` ${bob.shows.slice(0, 2).toLowerCase()} ${bob.shows.slice(2)}`;
	assert.isUndefined((await give({ to: { id: typed }, team: { tid: 5 } })).why);
	assert.deepInclude(called(room, "Bob"), { team: { tid: 5 }, uids: ["bob"] });
	assert.equal(room.shown!.teams[5]!.name, "Bob");
	assert.include(room.shown!.uids, "bob");
	assert.deepEqual(g.get("userTids"), [1, 2, 3, 5]);

	// The team is that Bob's, whatever the other calls himself.
	const before = room.versions.length;
	assert.equal(
		(await asks(room, host, fake, "hello", { name: "Bob" })).why,
		"You're a viewer in this league.",
	);
	const theirs = makesMove(room, 5, bob);
	const others = makesMove(room, 5, fake);
	await host.wake();
	assert.isUndefined(room.why(theirs));
	assert.equal(room.why(others), "You don't have a team in this league.");
	assert.equal(room.versions.length, before + 1);

	// Two of one name don't look the same once they both have a part.
	await give({ to: { id: fake.shows }, team: { tid: 6 } });
	assert.deepInclude(called(room, "Bob (2)"), { team: { tid: 6 } });
	assert.equal(await differing(room, await sharedRows()), 0);
}, 120_000);

test("a GM makes their moves, an assistant and a viewer none", async () => {
	const { room, host, boss } = await start();
	const ann = joins(room, "ann", "Ann");
	const move = (from: Device) => makesMove(room, 1, from);
	const refused = move(ann);
	await host.wake();
	assert.equal(room.why(refused), "You don't have a team in this league.");
	await asks(room, host, boss, "give", {
		to: { id: ann.shows },
		team: { tid: 1, assistant: true },
	});
	assert.equal(room.shown!.teams[1]!.name, "GM 1");
	const assistants = move(ann);
	const theirs = move({ key: teamKey(1) });
	await host.wake();
	assert.equal(room.why(assistants), "Only the team's GM can do that.");
	assert.isUndefined(room.why(theirs));
	const what = { picksAway: [3] };
	assert.isDefined((await asks(room, host, ann, "alerts", what)).why);
	const gm1 = { uid: "gm1", key: teamKey(1) };
	assert.isUndefined((await asks(room, host, gm1, "alerts", what)).why);
	assert.deepEqual(room.shown!.teams[1]!.alerts, what);
	for (const label of ["playMenu.day", "playMenu.stop"]) {
		const id = room.move(1, label);
		await host.wake();
		assert.equal(room.why(id), "Only a commissioner or mod can do that.");
	}

	// The GM leaves: the computer's again, and the assistant is still one.
	const gm = { uid: "gm1", key: teamKey(1) };
	const { id } = called(room, "GM 1")!;
	assert.isUndefined(
		(await asks(room, host, gm, "give", { to: { person: id }, team: null }))
			.why,
	);
	assert.isUndefined(called(room, "GM 1"));
	assert.deepEqual(g.get("userTids"), [2, 3]);
	assert.isDefined(called(room, "Ann"));
	const late = move(gm);
	await host.wake();
	assert.equal(room.why(late), "You don't have a team in this league.");
}, 120_000);

test("a team's board is for the devices it has now, and no others", async () => {
	const { room, host, boss } = await start();
	const mine = { uid: "gm1", key: teamKey(1) };
	// (A room from before the server kept count of them.)
	assert.deepEqual(room.readers, { 1: ["gm1"], 2: ["gm2"], 3: ["gm3"] });
	room.readers = {};
	delete room.host.readers;
	makesMove(room, 2, { uid: "gm2", key: teamKey(2) });
	await host.wake();
	assert.deepEqual(room.readers, { 1: ["gm1"], 2: ["gm2"], 3: ["gm3"] });

	// Another device of theirs, and an assistant.
	const { value } = await asks(room, host, mine, "makePassword", {
		device: true,
	});
	const tablet = phone("tablet");
	const { password } = value;
	assert.isUndefined(
		(await asks(room, host, tablet, "password", { password })).why,
	);
	assert.deepEqual(room.readers[1], ["tablet", "gm1"]);
	const ann = joins(room, "ann", "Ann");
	await asks(room, host, boss, "give", {
		to: { id: ann.shows },
		team: { tid: 1, assistant: true },
	});
	assert.deepEqual(room.readers[1], ["tablet", "gm1", "ann"]);

	// Signed out, taken off the team, and somebody else in their place.
	await asks(room, host, mine, "signOut");
	assert.deepEqual(room.readers[1], ["gm1", "ann"]);
	await asks(room, host, boss, "give", {
		to: { person: called(room, "Ann")!.id },
		team: null,
	});
	assert.deepEqual(room.readers[1], ["gm1"]);
	const bob = joins(room, "bob", "Bob");
	await asks(room, host, boss, "give", {
		to: { id: bob.shows },
		team: { tid: 1 },
	});
	assert.deepEqual(room.readers, { 1: ["bob"], 2: ["gm2"], 3: ["gm3"] });
	await asks(room, host, boss, "give", {
		to: { person: called(room, "Bob")!.id },
		team: null,
	});
	assert.deepEqual(room.readers[1], []);
}, 120_000);

test("everybody changes only those below them", async () => {
	const { room, host, boss } = await start([1, 2, 3, 4]);
	const give = (from: Device, name: string, part: unknown) =>
		asks(room, host, from, "give", {
			to: { person: called(room, name)!.id },
			...(part as object),
		});
	const gm = (tid: number) => ({ uid: `gm${tid}`, key: teamKey(tid) });
	assert.isUndefined(
		(await give(boss, "GM 1", { level: "coCommissioner" })).why,
	);
	assert.isUndefined((await give(gm(1), "GM 2", { level: "mod" })).why);

	const boss1 = { level: "commissioner" };
	for (const [from, name, part] of [
		// Of a GM's: nothing but to leave.
		[gm(3), "GM 4", { team: null }],
		[gm(3), "GM 3", { team: { tid: 9 } }],
		[gm(3), "GM 3", { level: "mod" }],
		// Of a mod's: no level, and nobody who has one.
		[gm(2), "GM 2", { level: "coCommissioner" }],
		[gm(2), "GM 3", { level: "mod" }],
		[gm(2), "GM 1", { team: null }],
		[gm(2), "GM 1", { level: null }],
		[gm(2), "Boss", { level: null }],
		[gm(2), "GM 3", { team: { tid: 1 } }],
		// Of a co-commissioner's: not the commissioner, and no other like them.
		[gm(1), "Boss", { level: null }],
		[gm(1), "Boss", { level: "mod" }],
		[gm(1), "GM 1", boss1],
		[gm(1), "GM 3", boss1],
		[gm(1), "GM 3", { level: "coCommissioner" }],
		// And the league always has a commissioner.
		[boss, "Boss", { level: null }],
	] as const) {
		const before = structuredClone(room.shown);
		const { why } = await give(from, name, part);
		assert.equal(why, NO, `${name} ${JSON.stringify(part)}`);
		assert.deepEqual(room.shown, before);
	}

	// A mod runs the teams.
	assert.isUndefined((await give(gm(2), "GM 3", { team: null })).why);
	assert.isUndefined(called(room, "GM 3"));
	assert.isUndefined((await give(gm(2), "GM 4", { team: { tid: 9 } })).why);
	assert.deepEqual(g.get("userTids"), [1, 2, 9]);
	// (In somebody's place: they're without one.)
	assert.isUndefined((await give(gm(2), "GM 2", { team: { tid: 9 } })).why);
	assert.isUndefined(called(room, "GM 4"));
	assert.deepEqual(g.get("userTids"), [1, 9]);
	for (const team of [
		{ tid: 99 },
		{ tid: "1" },
		{},
		"1",
		{ tid: 4, assistant: 1 },
	]) {
		assert.isDefined((await give(boss, "GM 1", { team })).why);
	}

	// The commissioner's part goes to somebody else, and only one has it.
	assert.isUndefined((await give(boss, "GM 1", boss1)).why);
	assert.equal(called(room, "GM 1")!.level, "commissioner");
	assert.equal(called(room, "Boss")!.level, "coCommissioner");
	assert.isUndefined((await give(gm(1), "Boss", { level: null })).why);
	assert.isUndefined(called(room, "Boss"));
	assert.equal(
		(await give(boss, "GM 1", { level: null })).why,
		"You're a viewer in this league.",
	);
}, 240_000);

test("a level is gone at once, for what comes in the same breath too", async () => {
	const { room, host, boss } = await start();
	const person = called(room, "GM 1")!.id;
	await asks(room, host, boss, "give", { to: { person }, level: "mod" });
	assert.equal(called(room, "GM 1")!.level, "mod");
	const down = room.send({
		name: "give",
		param: { to: { person }, level: null },
		...boss,
	});
	const sim = room.move(1, "playMenu.day");
	const again = room.send({
		name: "give",
		param: { to: { person }, level: "mod" },
		...boss,
	});
	const after = room.move(1, "playMenu.day");
	await host.wake();
	assert.isUndefined(room.why(down));
	assert.equal(room.why(sim), "Only a commissioner or mod can do that.");
	assert.isUndefined(room.why(again));
	assert.isUndefined(room.why(after));
	assert.equal(await differing(room, await sharedRows()), 0);
}, 120_000);

test("a mod keeps the league moving, and changes nothing else", async () => {
	const { room, host, boss } = await start();
	const ann = joins(room, "ann", "Ann");
	await asks(room, host, boss, "give", { to: { id: ann.shows }, level: "mod" });
	// (With no team: there is still one on their screen.)
	const press = async (label: string, param?: unknown) => {
		const id = presses(room, ann, 7, label, param);
		await host.wake();
		return room.why(id);
	};
	assert.isUndefined(await press("playMenu.day"));
	const [game] = await idb.cache.schedule.getAll();
	assert.isUndefined(await press("actions.simGame", game!.gid));
	assert.isUndefined(await press("playMenu.stop"));
	for (const [label, param] of [
		["main.updateGameAttributes", { salaryCap: 1 }],
		["main.updateGameAttributesGodMode", { godMode: true }],
		["main.contestSetPlayers", { type: "dunk", players: [] }],
		["toolsMenu.autoPlaySeasons", {}],
	] as const) {
		assert.equal(await press(label, param), "Only a commissioner can do that.");
	}
	assert.equal(
		await press("main.releasePlayer", rosterMove(7)),
		"You don't have a team in this league.",
	);
	assert.equal(
		(await asks(room, host, ann, "rewind", {})).why,
		"Only a commissioner can do that.",
	);
	assert.equal(
		(await asks(room, host, ann, "autoPlay", {})).why,
		"Not a schedule",
	);
}, 120_000);

test("a password gives its part once, whatever name whoever has it goes by", async () => {
	const { room, host, boss } = await start();
	const make = (from: Device, part: Part) =>
		asks(room, host, from, "makePassword", part);
	const uses = (from: Device, password: unknown, name = "Bob") =>
		asks(room, host, from, "password", { password, name });

	const { value: first } = await make(boss, { team: { tid: 5 } });
	assert.match(first.password, /^[2-9A-HJKMNP-Z]{4}-[2-9A-HJKMNP-Z]{4}$/);
	assert.notInclude(JSON.stringify(room.host), first.password);
	assert.notInclude(JSON.stringify(room.shown), first.password);
	assert.deepInclude(room.shown!.passwords[0], {
		by: "Boss",
		team: { tid: 5 },
	});
	// (Another for the same team: the first is off.)
	const { value: second } = await make(boss, { team: { tid: 5 } });
	const [bob, fake] = [phone("bob"), phone("fake")];
	assert.equal((await uses(bob, first.password)).why, "Wrong password.");
	assert.isUndefined(
		(await uses(bob, second.password.toLowerCase().replace("-", " "))).why,
	);
	assert.deepInclude(called(room, "Bob"), { team: { tid: 5 }, uids: ["bob"] });
	assert.deepEqual(room.shown!.passwords, []);
	assert.equal(
		(await uses(fake, second.password)).why,
		"That password has been used already.",
	);
	assert.isUndefined(called(room, "Bob (2)"));

	// It's as good as whoever made it is by then.
	const person = called(room, "GM 1")!.id;
	const give = (level: string | null) =>
		asks(room, host, boss, "give", { to: { person }, level });
	await give("mod");
	const mod = { uid: "gm1", key: teamKey(1) };
	assert.equal((await make(mod, { level: "mod" })).why, NO);
	assert.equal((await make(boss, { level: "commissioner" })).why, NO);
	const { value: theirs } = await make(mod, { team: { tid: 6 } });
	const { value: other } = await make(mod, {
		team: { tid: 7, assistant: true },
	});
	await give(null);
	assert.equal(
		(await uses(fake, theirs.password)).why,
		"That password doesn't work any more.",
	);
	// (Not used up by that: they're a mod again.)
	await give("mod");
	assert.isUndefined((await uses(fake, other.password, "Fay")).why);
	assert.deepEqual(called(room, "Fay")!.team, { tid: 7, assistant: true });

	// A level beside the team they have, and one that is cancelled or too old.
	const { value: level } = await make(boss, { level: "mod" });
	assert.isUndefined((await uses(bob, level.password)).why);
	assert.deepInclude(called(room, "Bob"), { level: "mod", team: { tid: 5 } });
	const { value: dropped } = await make(boss, { level: "coCommissioner" });
	assert.equal(
		(await asks(room, host, bob, "dropPassword", { id: dropped.id })).why,
		NO,
	);
	await asks(room, host, boss, "dropPassword", { id: dropped.id });
	assert.equal((await uses(fake, dropped.password)).why, "Wrong password.");
	const { value: old } = await make(boss, { team: { tid: 8 } });
	vi.setSystemTime(Date.now() + 8 * DAY);
	assert.match((await uses(fake, old.password)).why!, /too old/);
	assert.isUndefined(room.shown!.teams[8]);
}, 240_000);

test("guessing stops soon", async () => {
	const { room, host, boss } = await start();
	const { value } = await asks(room, host, boss, "makePassword", {
		team: { tid: 5 },
	});
	const guess = (uid: string, password: unknown) =>
		asks(room, host, phone(uid), "password", { password, name: "X" });
	for (const wrong of [
		"2222-2222",
		"",
		undefined,
		5,
		`bbgm-x-${"2".repeat(8)}`,
	]) {
		assert.equal((await guess("thief", wrong)).why, "Wrong password.");
	}
	assert.match((await guess("thief", value.password)).why!, /^Too many/);
	assert.isUndefined(room.shown!.teams[5]);
	// (Nobody else is held up by it, and nor are they for good.)
	vi.setSystemTime(Date.now() + 11 * MINUTE);
	assert.equal((await guess("thief", "2222-2222")).why, "Wrong password.");
	assert.isUndefined((await guess("bob", value.password)).why);
	assert.equal(room.shown!.teams[5]!.name, "X");
}, 120_000);

test("a person's other devices are theirs, and they sign them out", async () => {
	const { room, host } = await start();
	const mine = { uid: "gm1", key: teamKey(1) };
	const tablet = phone("tablet");
	const { value } = await asks(room, host, mine, "makePassword", {
		device: true,
	});
	assert.equal(room.shown!.passwords[0]!.person, "gm1");
	assert.match(
		(
			await asks(room, host, { uid: "gm2", key: teamKey(2) }, "password", {
				password: value.password,
				name: "GM 2",
			})
		).why!,
		/somebody else/,
	);
	const use = { password: value.password, name: "whoever" };
	assert.isUndefined((await asks(room, host, tablet, "password", use)).why);
	assert.deepEqual(called(room, "GM 1")!.uids, ["tablet", "gm1"]);
	const both = [mine, tablet].map((from) =>
		presses(room, from, 1, "main.updateSimAtTip", { tid: 1, simAtTip: true }),
	);
	await host.wake();
	assert.deepEqual(
		both.map((id) => room.why(id)),
		[undefined, undefined],
	);

	assert.isUndefined((await asks(room, host, tablet, "signOut")).why);
	assert.deepEqual(called(room, "GM 1")!.uids, ["tablet"]);
	assert.equal(
		(await asks(room, host, mine, "hello", { name: "GM 1" })).why,
		"You're a viewer in this league.",
	);
	// (An hour, no more.)
	const { value: late } = await asks(room, host, tablet, "makePassword", {
		device: true,
	});
	vi.setSystemTime(Date.now() + 2 * HOUR);
	const { why } = await asks(room, host, mine, "password", {
		password: late.password,
		name: "",
	});
	assert.match(why!, /too old/);
}, 120_000);

test("a device whose uid is new is still its person's, by its key", async () => {
	const { room, host } = await start();
	const { key } = { key: teamKey(1) };
	assert.isUndefined(
		(await asks(room, host, { key, uid: "new" }, "hello", { name: "Jo" })).why,
	);
	assert.deepInclude(called(room, "Jo"), { uids: ["new"], team: { tid: 1 } });
	// And one that lost its key, by its uid: nobody else gets to say so.
	const other = hashOfKey("made again");
	assert.isUndefined(
		(
			await asks(room, host, { key: other, uid: "new" }, "hello", {
				name: "GM 2",
			})
		).why,
	);
	assert.deepInclude(called(room, "GM 2 (2)"), { team: { tid: 1 } });
	assert.isDefined(
		(await asks(room, host, { key: other }, "hello", { name: "X" })).why,
	);
}, 120_000);

test("the server's owner is the commissioner again, on any device", async () => {
	const { room, host, boss } = await start();
	room.host.people!.list[0]!.owner = true;
	const name = `bbgm-k3m9w2p7qd-${OWNER_KEY}`;
	const lost = phone("lost and found");
	const comes = (from: Device, password: string) =>
		asks(room, host, from, "password", { password, name: "Boss" });
	assert.isUndefined((await comes(lost, name)).why);
	assert.deepInclude(called(room, "Boss"), {
		level: "commissioner",
		uids: ["lost and found", "boss"],
	});
	// Given away, and taken back.
	const person = called(room, "GM 1")!.id;
	await asks(room, host, boss, "give", {
		to: { person },
		level: "commissioner",
	});
	await asks(room, host, { uid: "gm1", key: teamKey(1) }, "give", {
		to: { person: "boss" },
		level: null,
	});
	assert.isUndefined(called(room, "Boss"));
	assert.isUndefined((await comes(boss, ` ${name.toUpperCase()} `)).why);
	assert.equal(called(room, "Boss")!.level, "commissioner");
	assert.equal(called(room, "GM 1")!.level, "coCommissioner");
	assert.equal(
		room.shown!.people.filter(({ level }) => level === "commissioner").length,
		1,
	);
}, 120_000);

test("a league from before has its people by the keys they had", async () => {
	const room = await quietRoom(20);
	delete room.host.people;
	Object.assign(room.host, {
		commissioner: hashOfKey(hashOfKey("the league's")),
		seats: {
			0: { name: "" },
			4: { name: "Al", key: hashOfKey(teamKey(4)), uid: "al" },
			5: { name: "Bo", key: hashOfKey(teamKey(5)) },
		},
	});
	const host = server(room);
	await host.wake();
	assert.deepEqual(
		room.shown!.people.map(({ name, team, uids }) => [name, team!.tid, uids]),
		[
			["Al", 4, ["al"]],
			["Bo", 5, []],
		],
	);
	assert.deepEqual(g.get("userTids"), [4, 5]);
	assert.notProperty(room.host, "seats");
	const commissioner = hashOfKey("the league's");
	const comes = (from: Device) =>
		asks(room, host, from, "hello", { name: "Al", commissioner });
	assert.isUndefined((await comes({ key: teamKey(4), uid: "al" })).why);
	assert.deepInclude(called(room, "Al"), {
		level: "commissioner",
		team: { tid: 4 },
	});
	// (That key has done what it was for.)
	assert.isDefined((await comes(phone("another"))).why);
	assert.isUndefined(
		(
			await asks(room, host, { key: teamKey(5), uid: "bo" }, "hello", {
				name: "Bo",
			})
		).why,
	);
	assert.deepEqual(called(room, "Bo")!.uids, ["bo"]);
	assert.notInclude(JSON.stringify(room.shown), hashOfKey(teamKey(4)));
}, 120_000);

test("a rewind brings nobody back, and no password", async () => {
	const { room, host, boss } = await start();
	const [save] = room.list.saves;
	const bob = joins(room, "bob", "Bob");
	const { value } = await asks(room, host, boss, "makePassword", {
		team: { tid: 5 },
	});
	await asks(room, host, bob, "password", {
		password: value.password,
		name: "Bob",
	});
	await asks(room, host, boss, "give", { to: { person: "gm1" }, team: null });
	presses(room, boss, 2, "playMenu.day");
	await host.wake();
	const { why } = await asks(room, host, boss, "rewind", { to: save!.id });
	assert.isUndefined(why);
	assert.deepEqual(g.get("userTids"), [2, 3, 5]);
	assert.isUndefined(called(room, "GM 1"));
	assert.equal(called(room, "Bob")!.team!.tid, 5);
	const { why: again } = await asks(room, host, phone("x"), "password", {
		password: value.password,
		name: "X",
	});
	assert.equal(again, "That password has been used already.");
	assert.equal(await differing(room, await sharedRows()), 0);
}, 120_000);
