import { assert, beforeAll, test } from "vitest";
import { applyRealTeamInfo } from "./applyRealTeamInfo.ts";
import { realTeamInfoSchema } from "./types.ts";
import generate from "../worker/core/team/generate.ts";
import { resetG } from "../test/helpers.ts";
import { helpers } from "./helpers.ts";
import type { RealTeamInfo } from "./types.ts";

beforeAll(() => {
	resetG();
});

test("works with no seasons", () => {
	const teamsDefault = helpers.getTeamsDefault();
	const t = generate(teamsDefault[0]);
	assert.strictEqual(t.abbrev, "ATL");
	assert.strictEqual(t.region, "Atlanta");
	assert.strictEqual(t.name, "Gold Club");
	assert.strictEqual(t.pop, 5.3);
	assert.deepStrictEqual(t.colors, ["#291091", "#ae7c00", "#00d1df"]);
	assert.strictEqual(t.imgURL, "/img/logos-primary/ATL.svg");
	t.srID = "foo";

	const realTeamInfo: RealTeamInfo = {
		foo: {
			abbrev: "FOO",
			region: "Foo",
			name: "Foofoo",
			pop: 2.5,
			colors: ["#000000", "#0000ff", "#ff0000"],
			jersey: "foo",
			imgURL: "/foo.png",
		},
	};

	applyRealTeamInfo(t, realTeamInfo, 2016);

	assert.strictEqual(t.abbrev, "FOO");
	assert.strictEqual(t.region, "Foo");
	assert.strictEqual(t.name, "Foofoo");
	assert.strictEqual(t.pop, 2.5);
	assert.deepStrictEqual(t.colors, ["#000000", "#0000ff", "#ff0000"]);
	assert.strictEqual(t.jersey, "foo");
	assert.strictEqual(t.imgURL, "/foo.png");
});

test("works with season", () => {
	const teamsDefault = helpers.getTeamsDefault();
	const t = generate(teamsDefault[0]);
	t.srID = "foo";

	const realTeamInfo: RealTeamInfo = {
		foo: {
			abbrev: "FOO",
			region: "Foo",
			name: "Foofoo",
			pop: 2.5,
			colors: ["#000000", "#0000ff", "#ff0000"],
			jersey: "foo",
			imgURL: "/foo.png",
			seasons: {
				2014: {
					name: "Foo",
				},
				2016: {
					name: "Bar",
				},
			},
		},
	};

	applyRealTeamInfo(t, realTeamInfo, 2016);

	assert.strictEqual(t.abbrev, "FOO");
	assert.strictEqual(t.region, "Foo");
	assert.strictEqual(t.name, "Bar");
	assert.strictEqual(t.pop, 2.5);
	assert.deepStrictEqual(t.colors, ["#000000", "#0000ff", "#ff0000"]);
	assert.strictEqual(t.jersey, "foo");
	assert.strictEqual(t.imgURL, "/foo.png");
});

test("ignores future season", () => {
	const teamsDefault = helpers.getTeamsDefault();
	const t = generate(teamsDefault[0]);
	t.srID = "foo";

	const realTeamInfo: RealTeamInfo = {
		foo: {
			abbrev: "FOO",
			region: "Foo",
			name: "Foofoo",
			pop: 2.5,
			colors: ["#000000", "#0000ff", "#ff0000"],
			jersey: "foo",
			imgURL: "/foo.png",
			seasons: {
				2014: {
					name: "Foo",
				},
				2016: {
					name: "Bar",
				},
			},
		},
	};

	applyRealTeamInfo(t, realTeamInfo, 2000);

	assert.strictEqual(t.abbrev, "FOO");
	assert.strictEqual(t.region, "Foo");
	assert.strictEqual(t.name, "Foofoo");
	assert.strictEqual(t.pop, 2.5);
	assert.deepStrictEqual(t.colors, ["#000000", "#0000ff", "#ff0000"]);
	assert.strictEqual(t.jersey, "foo");
	assert.strictEqual(t.imgURL, "/foo.png");
});

test("its home building, as the broadcasts name it, season by season", () => {
	const teamsDefault = helpers.getTeamsDefault();
	const t = generate(teamsDefault[0]);
	t.srID = "foo";
	const realTeamInfo: RealTeamInfo = {
		foo: {
			venue: { name: "Old Barn", city: "Foo", state: "FO" },
			seasons: {
				2010: { venue: { name: "New Dome", city: "Foo", state: "FO" } },
			},
		},
	};
	applyRealTeamInfo(t, realTeamInfo, 2005);
	assert.deepStrictEqual(t.venue, {
		name: "Old Barn",
		city: "Foo",
		state: "FO",
	});
	applyRealTeamInfo(t, realTeamInfo, 2016);
	assert.deepStrictEqual(t.venue, {
		name: "New Dome",
		city: "Foo",
		state: "FO",
	});
	// (The same again: nothing changed.)
	assert.isFalse(applyRealTeamInfo(t, realTeamInfo, 2016));
});

test("a building's signs of a kind this version can't put up are left out, the rest of the file kept", () => {
	const venue = (ads: unknown[]) =>
		realTeamInfoSchema.parse({ BOS: { venue: { name: "Garden", ads } } }).BOS!
			.venue;
	const good = { text: "Bank", on: ["boardTop"] };
	assert.deepEqual(venue([good, { text: "Beer", on: ["blimp"] }]), {
		name: "Garden",
		ads: [good],
	} as any);
});
