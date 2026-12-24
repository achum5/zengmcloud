import { createHash } from "node:crypto";
import { assert, describe, test } from "vitest";
import {
	deviceIdFrom,
	LETTERS,
	levelsToGive,
	mayChangeLevel,
	mayChangeTeam,
	newPassword,
	readDeviceId,
	readPassword,
	type Level,
} from "./leaguePeople.ts";

const boss = { id: "boss", level: "commissioner", team: { tid: 0 } } as const;
const co = { id: "co", level: "coCommissioner", team: { tid: 1 } } as const;
const mod = { id: "mod", level: "mod", team: { tid: 2 } } as const;
const mod2 = { id: "mod2", level: "mod" } as const;
const gm = { id: "gm", team: { tid: 3 } };
const helper = { id: "helper", team: { tid: 3, assistant: true } } as const;
const everybody = [boss, co, mod, mod2, gm, helper];

describe("levels", () => {
	const mayGive = (by: (typeof everybody)[number]) =>
		everybody.flatMap((who) =>
			([undefined, "mod", "coCommissioner", "commissioner"] as const)
				.filter((to) => to !== (who as { level?: Level }).level)
				.filter((to) => mayChangeLevel(by, who, to))
				.map((to) => `${who.id}: ${to ?? "none"}`),
		);

	test("the commissioner changes everybody's but their own", () => {
		assert.deepEqual(mayGive(boss), [
			"co: none",
			"co: mod",
			"co: commissioner",
			"mod: none",
			"mod: coCommissioner",
			"mod: commissioner",
			"mod2: none",
			"mod2: coCommissioner",
			"mod2: commissioner",
			"gm: mod",
			"gm: coCommissioner",
			"gm: commissioner",
			"helper: mod",
			"helper: coCommissioner",
			"helper: commissioner",
		]);
	});

	test("a co-commissioner makes mods, unmakes them, and may step down", () => {
		assert.deepEqual(mayGive(co), [
			"co: none",
			"co: mod",
			"mod: none",
			"mod2: none",
			"gm: mod",
			"helper: mod",
		]);
		assert.deepEqual(levelsToGive(co), ["mod"]);
	});

	test("a mod gives nobody a level, and nobody without one does", () => {
		assert.deepEqual(mayGive(mod), ["mod: none"]);
		assert.deepEqual(mayGive(gm), []);
		assert.deepEqual(mayGive(helper), []);
		assert.isFalse(mayChangeLevel(undefined, gm, "mod"));
	});
});

describe("teams", () => {
	const free = { tid: 9 };

	test("a mod puts anybody below them on a team, themselves too", () => {
		assert.isTrue(mayChangeTeam(mod, undefined, free));
		assert.isTrue(mayChangeTeam(mod, gm, free));
		assert.isTrue(mayChangeTeam(mod, gm, undefined));
		assert.isTrue(mayChangeTeam(mod, mod, free));
		assert.isTrue(mayChangeTeam(mod, undefined, { tid: 3 }, gm));
	});

	test("but nobody at their level or above, nor on one of theirs", () => {
		for (const who of [boss, co, mod2]) {
			assert.isFalse(mayChangeTeam(mod, who, free), who.id);
			assert.isFalse(mayChangeTeam(mod, who, undefined), who.id);
		}
		for (const there of [boss, co]) {
			assert.isFalse(mayChangeTeam(mod, gm, there.team, there), there.id);
			assert.isFalse(mayChangeTeam(mod, mod, there.team, there), there.id);
			// (An assistant takes it from nobody.)
			assert.isTrue(
				mayChangeTeam(mod, gm, { ...there.team, assistant: true }, there),
			);
		}
	});

	test("their own is theirs to give away, and to leave", () => {
		for (const by of [boss, co, mod]) {
			assert.isTrue(mayChangeTeam(by, undefined, by.team, by), by.id);
		}
		for (const who of everybody) {
			assert.isTrue(mayChangeTeam(who, who, undefined), who.id);
		}
	});

	test("nobody without a level gives any, not even themselves", () => {
		for (const by of [gm, helper, undefined]) {
			assert.isFalse(mayChangeTeam(by, by, free));
			assert.isFalse(mayChangeTeam(by, undefined, free));
			assert.isFalse(mayChangeTeam(by, by, { tid: 3 }, gm));
		}
		assert.isFalse(mayChangeTeam(gm, undefined, gm.team, gm));
	});
});

test("IDs and passwords are read however they are typed", () => {
	const id = deviceIdFrom(createHash("sha256").update("a uid").digest());
	assert.match(id, new RegExp(`^[${LETTERS}]{5}$`));
	assert.strictEqual(
		readDeviceId(` ${id.slice(0, 2)}-${id.slice(2).toLowerCase()} `),
		id,
	);
	assert.isUndefined(readDeviceId(`${id}2`));

	const password = newPassword();
	assert.match(password, new RegExp(`^[${LETTERS}]{4}-[${LETTERS}]{4}$`));
	assert.strictEqual(
		readPassword(password.toLowerCase().replace("-", " ")),
		password.replace("-", ""),
	);
	assert.isUndefined(readPassword(password.slice(1)));
	assert.notStrictEqual(newPassword(), newPassword());
});
