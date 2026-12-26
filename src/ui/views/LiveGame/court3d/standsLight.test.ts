import { readFileSync } from "node:fs";
import { assert, describe, test } from "vitest";
import {
	ARENA_BOWLS,
	BOWL_MATERIALS,
	COLLEGE_BOWLS,
	parseBowl,
	builtAs,
	isOldBuilding,
} from "./bowlData.ts";
import { LIT_MOST } from "./gpu/courtsidePeople.ts";
import {
	downLight,
	FLOOR_ON_TV,
	HOUSE_FROM,
	HOUSE_TO,
	houseLight,
	houseShellGlsl,
	houseTold,
	leastSeen,
	lightFor,
	seenLight,
	STANDS_ON_TV,
} from "./standsLight.ts";

const bowlOf = (key: string) => {
	const b = readFileSync(`public/img/arena/bowl-${key}.bin`);
	return parseBowl(
		b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength) as ArrayBuffer,
	);
};
// The light on a seat across the court there, of those so high up.
const litAt = (key: string, from: number, to: number) => {
	const bowl = bowlOf(key);
	const [first, over] = houseLight(bowl, STANDS_ON_TV[key]);
	const lights: number[] = [];
	for (let i = 0; i < bowl.seats * 4; i += 4) {
		const z = bowl.seat[i + 2]! * bowl.unit;
		if (bowl.seat[i + 1]! < 0 && z >= from && z < to) {
			const l = (bowl.seatLight[i + 1]! / 255) ** 2 * bowl.brightest;
			lights.push(l * (z < (HOUSE_FROM + HOUSE_TO) / 2 ? first : over));
		}
	}
	return lights.reduce((a, b) => a + b, 0) / lights.length;
};

describe("how light the stands are", () => {
	test("every real building's is measured off its own broadcasts", () => {
		for (const key of Object.keys(ARENA_BOWLS)) {
			assert.isDefined(STANDS_ON_TV[builtAs(key)], key);
			// (Of an old building's floor there is no picture good enough.)
			if (!isOldBuilding(key)) {
				assert.isDefined(FLOOR_ON_TV[key], key);
			}
		}
	});

	test("none is turned up or down past what its bake holds up to", () => {
		for (const key of Object.keys(STANDS_ON_TV)) {
			for (const k of houseLight(bowlOf(key), STANDS_ON_TV[key])) {
				assert.isAtLeast(k, 0.12, key);
				assert.isAtMost(k, 3, key);
			}
		}
	});

	test("San Antonio's and Brooklyn's crowds sit in the dark, Denver's and Phoenix's don't", () => {
		for (const dark of ["sanantonio", "brooklyn"]) {
			for (const light of ["denver", "phoenix"]) {
				assert.isBelow(litAt(dark, 0, 6) * 2, litAt(light, 0, 6));
				assert.isBelow(litAt(dark, 6, 12) * 3, litAt(light, 6, 12));
			}
		}
	});

	test("one nobody has measured is as it was baked", () => {
		assert.deepEqual(houseLight(bowlOf("cameron"), undefined), [1, 1]);
	});

	test("a building baked twice as light comes out the same", () => {
		const bowl = bowlOf("chicago");
		const tv = STANDS_ON_TV.chicago;
		const once = houseLight(bowl, tv);
		const twice = houseLight({ ...bowl, brightest: bowl.brightest * 2 }, tv);
		for (const i of [0, 1] as const) {
			assert.closeTo(twice[i] * 2, once[i], 1e-6);
		}
	});

	test("lighter on the picture takes more light", () => {
		assert.isBelow(lightFor(0.01), lightFor(0.05));
	});

	test("from a seat, nothing round him is black, the darkest building's either", () => {
		const bowl = bowlOf("philadelphia");
		const least = leastSeen({
			...bowl,
			house: houseLight(bowl, STANDS_ON_TV.philadelphia),
		});
		assert.isAbove(seenLight(0, least, 3), 0.1);
		// (Across the building it is as dark as it is kept.)
		assert.isBelow(seenLight(0, least, 150), 0.05);
		assert.equal(seenLight(1, least, 3), 1);
	});

	test("the rooms and the roof keep their own", () => {
		const told = houseTold({ brightest: 8, house: [0.5, 0.25] });
		assert.deepEqual([...told], [8, 4, 2]);
		const own = /\((.*)\);/
			.exec(houseShellGlsl(BOWL_MATERIALS).split("OWN")[1]!)![1]!
			.split(", ");
		assert.lengthOf(own, BOWL_MATERIALS.length);
		assert.equal(own[BOWL_MATERIALS.indexOf("suiteWall")], "true");
		assert.equal(own[BOWL_MATERIALS.indexOf("concrete")], "false");
	});

	test("down by the floor each building's own: Golden State's front row in the light, Chicago's not", () => {
		const all = Object.values(FLOOR_ON_TV).map((tv) => downLight(tv));
		const seats = Object.entries(FLOOR_ON_TV)
			.filter(
				([key]) =>
					!(key in COLLEGE_BOWLS) &&
					!ARENA_BOWLS[key]?.homes?.every(({ to }) => to !== undefined),
			)
			.map(([, tv]) => downLight(tv).seats)
			.sort((a, b) => a - b);
		// (The middle one's of the NBA's as they were made: the colleges' small
		// gyms are lighter, more of them each time. The NBA's of today, too: of
		// one closed since there is seldom a picture to measure it off.)
		assert.closeTo(seats[seats.length >> 1]!, 1, 0.05);
		assert.isAbove(
			downLight(FLOOR_ON_TV.goldenstate).seats,
			downLight(FLOOR_ON_TV.chicago).seats * 1.5,
		);
		for (const { seats, floor } of all) {
			// (What the card can be told of it: see gpu/courtsidePeople.ts.)
			assert.isAtMost(seats, LIT_MOST);
			// (No floor lighter than the white on it: a maple floor's most.)
			assert.isAtMost(floor ** 2.2 * 0.66, 0.8);
			assert.isAtLeast(floor, 0.8);
		}
		assert.deepEqual(downLight(undefined), { seats: 1, floor: 1 });
	});
});
