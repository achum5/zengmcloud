import { assert, test } from "vitest";
import { schoolTid } from "../../../../common/college.ts";
import { arenaNamed } from "./ArenaName.tsx";

test("the building's name: Team Info's, its town's own, or a neutral floor's", () => {
	const home = {
		region: "Foo",
		abbrev: "FOO",
		colors: ["#111111", "#222222", "#333333"] as [string, string, string],
	};
	const looks = { titles: [], retired: [] };
	const named = { name: "Old Barn", city: "Foo", state: "FO" };
	const own = arenaNamed({ ...looks, named }, home)!;
	assert.strictEqual(own.name, "Old Barn");
	assert.strictEqual(own.town, "Foo, FO");
	assert.strictEqual(own.abbrev, "FOO");
	const none = arenaNamed(looks, home)!;
	assert.strictEqual(none.name, "Foo Arena");
	assert.isUndefined(none.town);
	const site = { city: "Bar", state: "BA", seats: 9000 };
	const neutral = arenaNamed({ ...looks, site }, home)!;
	assert.strictEqual(neutral.name, "Bar Arena");
	assert.isUndefined(neutral.colors);
	assert.isUndefined(arenaNamed(undefined, undefined));
});

test("the Barn's 2026–27 name follows Minnesota's college game only", () => {
	const home = { region: "Minnesota", abbrev: "MIN", tid: schoolTid(3) };
	const arena = { titles: [], retired: [], capacity: 14625 };
	const card = arenaNamed(arena, home, 2027)!;
	assert.strictEqual(
		card.name,
		"The Barn by Blue Cross and Blue Shield of Minnesota",
	);
	assert.strictEqual(card.town, "Minneapolis, MN");
	assert.strictEqual(arenaNamed(arena, home, 2026)?.name, "Minnesota Arena");
	assert.strictEqual(
		arenaNamed(arena, { ...home, tid: 3 }, 2027)?.name,
		"Minnesota Arena",
	);
	assert.strictEqual(
		arenaNamed({ ...arena, own: { building: "knight" } }, home, 2027)?.name,
		"Minnesota Arena",
	);
	const named = { name: "School Info" };
	assert.strictEqual(
		arenaNamed({ ...arena, named }, home, 2027)?.name,
		named.name,
	);
	const site = { city: "Chicago", seats: 19000, arena: "Finals" };
	assert.strictEqual(arenaNamed({ ...arena, site }, home, 2027)?.name, site.arena);
});
