import { assert, test } from "vitest";
import { makeCamera, project } from "./camera.ts";
import { jumbotronShown, jumboShape, makeJumbotron } from "./jumbotron.ts";

test("The Barn Canvas board follows the Blender centerhung profile", () => {
	const teams = { home: undefined, away: undefined, logos: [] as [], ads: [] };
	const { shape } = makeJumbotron("cube", teams, "barn");
	assert.equal(shape.tiers.length, 8);
	assert.equal(shape.cables.length, 4);
	assert.equal(shape.speakers.length, 0);
	const video = shape.tiers.filter(t => t.video);
	assert.lengthOf(video, 1);
	const main = video[0]!;
	assert.closeTo(main.video!.width * 12, 164, 1e-6);
	assert.closeTo(main.video!.height * 12, 139, 1e-6);
	assert.lengthOf(main.sides.filter(side => "pic" in side), 4);
	assert.isAbove(main.upper![0]!.y, main.foot[0]!.y);
	for (const [i, tier] of shape.tiers.entries()) {
		if (i > 0) {
			const previous = shape.tiers[i - 1]!;
			assert.equal(previous.z1, tier.z0);
			assert.deepEqual(previous.upper, tier.foot);
		}
		assert.equal(tier.sides.length, tier.foot.length);
	}
	assert.deepEqual(makeJumbotron("cube", teams).shape, jumboShape("cube"));
});

test("The Barn keeps the upright game view clear and shows the board from the corner", () => {
	const board = makeJumbotron("cube", {
		home: undefined, away: undefined, logos: [], ads: [],
	}, "barn");
	const shot = { x: 47, y: 25, z: 4, width: 113 };
	const main = makeCamera(shot, 1100, 620);
	const crown = board.shape.tiers.at(-1)!;
	assert.isBelow(project(main, { ...crown.foot[0]!, z: crown.z1 }).y, 0);
	assert.isFalse(jumbotronShown(main, board));
	const corner = makeCamera({ ...shot, z: 20, width: 184 }, 1100, 620, {
		at: { x: 0, y: 88, z: 16 }, back: 0, high: 0, slide: 0, upright: false,
	});
	assert.isTrue(jumbotronShown(corner, board));
});
