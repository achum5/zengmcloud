import { assert, describe, test } from "vitest";
import { type PicCanvas, pen2d } from "../canvases.ts";
import { FLAT } from "../hungFlat.ts";
import {
	ART_H,
	ART_JERSEY,
	ART_PANELS,
	ART_W,
	kitArtFromPixels,
} from "../kitArt.ts";
import { teamUniform } from "../teamUniform.ts";
import { paintJersey, stallJerseys } from "./stallJersey.ts";

// WHAT HANGS IN A TEAM'S LOCKER ROOM, its uniform a picture (see
// teamUniform.ts, hungJersey.ts): the picture's back, not its plain colors.

const team = {
	region: "Boston",
	name: "Testers",
	abbrev: "BOS",
	colors: ["#0b7a4b", "#ffffff", "#000000"] as [string, string, string],
};
// (Purple, the top quarter of its back orange.)
const picture = () => {
	const data = new Uint8ClampedArray(ART_W * ART_H * 4);
	const paint = (
		x: number,
		y: number,
		w: number,
		h: number,
		c: [number, number, number],
	) => {
		for (let j = y; j < y + h; j++) {
			for (let i = x; i < x + w; i++) {
				data.set([...c, 255], (j * ART_W + i) * 4);
			}
		}
	};
	paint(0, ART_JERSEY.y, ART_W, ART_JERSEY.h, [120, 40, 160]);
	const { back } = ART_PANELS;
	paint(
		back.x,
		ART_JERSEY.y,
		back.w,
		Math.round(ART_JERSEY.h * 0.25),
		[240, 130, 20],
	);
	return kitArtFromPixels(data, ART_W, ART_H, "test")!;
};
const at = (c: PicCanvas, x: number, y: number) => [
	...pen2d(c)!.getImageData(
		Math.round(x * c.width),
		Math.round(y * c.height),
		1,
		1,
	).data,
];
const near = (a: number[], b: number[]) =>
	a.slice(0, 3).every((v, i) => Math.abs(v - b[i]!) < 25);

describe("the jerseys in the stalls", () => {
	test("are the team's own picture, as far down as on a man", () => {
		const own = stallJerseys(teamUniform(team, "home", picture()));
		const its = paintJersey(own, { lastName: "Last", number: "1" });
		// (Clear of his name, of the folds and of the trim: a quarter in.)
		assert.isTrue(near(at(its, 0.4, 0.1), [240, 130, 20]), "its top");
		assert.isTrue(near(at(its, 0.4, 0.9), [120, 40, 160]), "its foot");
		// (A quarter of the picture is not a quarter of the jersey: what he
		// tucks in is longer than what shows - see hungJersey.ts layArt.)
		assert.isFalse(near(at(its, 0.4, 0.24), [240, 130, 20]));
		// (Each man's his own; what they share left as it was.)
		assert.isAbove(own.blank.width, 0);
		assert.strictEqual(its.width, own.blank.width);
		assert.closeTo(its.width / its.height, FLAT.w / FLAT.l, 0.01);
	});
	test("are in its colors where it has none", () => {
		const plain = stallJerseys(teamUniform(team, "road", undefined));
		const road = teamUniform(team, "road", undefined).kit.jersey;
		const c = [1, 3, 5].map((i) => Number.parseInt(road.slice(i, i + 2), 16));
		assert.isTrue(near(at(paintJersey(plain), 0.4, 0.9), c));
	});
});
