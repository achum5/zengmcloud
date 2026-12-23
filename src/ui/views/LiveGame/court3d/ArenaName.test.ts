import { assert, test } from "vitest";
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
