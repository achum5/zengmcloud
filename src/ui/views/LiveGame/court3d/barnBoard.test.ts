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

test("The Barn's four baked suspension cables meet the same vault as Canvas", async () => {
	const { parseBoard } = await import("./gpu/scoreboard.ts");
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const { parseBowl, BOWL_MATERIALS } = await import("./bowlData.ts");
	const read = (file: string) =>
		Uint8Array.from(fs.readFileSync("public/img/arena/" + file)).buffer;
	const board = parseBoard(read("board-barn.bin"));
	const bowl = parseBowl(read("bowl-barn-deck.bin"));
	const ceiling = BOWL_MATERIALS.indexOf("ceiling");
	// The vault spans the court length. Read the two profile heights
	// bracketing the anchors from the actual baked ceiling.
	const ridge = new Map<number, number>();
	for (let i = 0; i < bowl.points; i++) {
		if (bowl.lightMat[i * 4 + 3] !== ceiling) continue;
		const y = bowl.pos[i * 3 + 1]! * bowl.unit;
		ridge.set(y, bowl.pos[i * 3 + 2]! * bowl.unit);
	}
	const { shape } = makeJumbotron("cube", {
		home: undefined, away: undefined, logos: [], ads: [],
	}, "barn");
	for (const anchor of shape.cables) {
		let top = -Infinity;
		for (let i = 0; i < board.pos.length; i += 4) {
			const x = board.pos[i]! * board.unit;
			const y = board.pos[i + 1]! * board.unit;
			if (Math.hypot(x - anchor.x, y - anchor.y) < 0.1) {
				top = Math.max(top, board.pos[i + 2]! * board.unit);
			}
		}
		const dy = anchor.y - 25;
		const center = ridge.get(25)!;
		const edge = ridge.get(25 + Math.sign(dy) * 15)!;
		const roof = center + (edge - center) * Math.abs(dy) / 15;
		assert.closeTo(top, roof, board.unit + bowl.unit);
		assert.closeTo(top, shape.cableTop!, board.unit);
	}
});
