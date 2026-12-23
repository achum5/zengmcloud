import { assert, test } from "vitest";
import { DRAW_ID_GLSL, drawIds, ManyDraws } from "./manyDraws.ts";

// (A card that has them all at once, none of it, or says it has and takes
// none: what was drawn on it, in order, and how many messages it took.)
const cardOf = (kind: "all" | "none" | "broken") => {
	const drawn: string[] = [];
	const card = { messages: 0, error: 0 };
	const gl = {
		TRIANGLES: 4,
		NO_ERROR: 0,
		UNSIGNED_INT: 5125,
		getError: () => {
			const e = card.error;
			card.error = 0;
			return e;
		},
		getExtension: (name: string) =>
			name === "WEBGL_multi_draw" && kind !== "none"
				? {
						multiDrawElementsInstancedWEBGL: (
							_mode: number,
							counts: Int32Array,
							c0: number,
							_type: number,
							from: Int32Array,
							f0: number,
							many: Int32Array,
							m0: number,
							n: number,
						) => {
							card.messages += 1;
							if (kind === "broken") {
								card.error = 1282;
								return;
							}
							for (let i = 0; i < n; i++) {
								drawn.push(
									`${counts[c0 + i]} from ${from[f0 + i]} x${many[m0 + i]}`,
								);
							}
						},
					}
				: null,
		drawElementsInstanced: (
			_mode: number,
			count: number,
			_type: number,
			from: number,
			many: number,
		) => {
			card.messages += 1;
			drawn.push(`${count} from ${from} x${many}`);
		},
	};
	return { gl: gl as unknown as WebGL2RenderingContext, drawn, card };
};
const THREE = ["30 from 0 x4", "60 from 120 x1", "9 from 360 x12"];
const three = (gl: WebGL2RenderingContext, draws: ManyDraws) => {
	draws.add(30, 0, 4);
	draws.add(60, 120, 1);
	draws.add(9, 360, 12);
	draws.draw(gl, gl.UNSIGNED_INT);
};

test("all at once where the card can, one by one where it can't: the same drawn", () => {
	const draws = new ManyDraws();
	for (const [kind, first, then] of [
		["all", 1, 1],
		["none", 3, 3],
		// (Asked once, and then as if it hadn't it.)
		["broken", 4, 3],
	] as const) {
		const { gl, drawn, card } = cardOf(kind);
		three(gl, draws);
		assert.deepEqual(drawn, THREE, kind);
		assert.strictEqual(card.messages, first, kind);
		three(gl, draws);
		assert.deepEqual(drawn, [...THREE, ...THREE], kind);
		assert.strictEqual(card.messages, first + then, kind);
	}
});

test("none left once drawn, and none drawn twice", () => {
	const draws = new ManyDraws();
	const { gl, drawn, card } = cardOf("all");
	three(gl, draws);
	draws.draw(gl, gl.UNSIGNED_INT);
	assert.strictEqual(drawn.length, 3);
	assert.strictEqual(card.messages, 1);
});

test("full: said so, and the rest of them drawn all the same", () => {
	const draws = new ManyDraws();
	const { gl, drawn } = cardOf("all");
	let n = 0;
	while (draws.add(3, n * 12, 1)) {
		n += 1;
	}
	draws.draw(gl, gl.UNSIGNED_INT);
	assert.strictEqual(drawn.length, n);
	assert.isTrue(draws.add(3, 0, 1));
});

test("a program that goes by which draw it is: told before each where the card can't", () => {
	const draws = new ManyDraws();
	const { gl, drawn } = cardOf("none");
	assert.isFalse(drawIds(gl));
	assert.include(DRAW_ID_GLSL(false), "uniform highp int drawId;");
	draws.add(30, 0, 4);
	draws.add(60, 120, 1);
	draws.draw(gl, gl.UNSIGNED_INT, (i) => drawn.push(`told ${i}`));
	assert.deepEqual(drawn, ["told 0", THREE[0], "told 1", THREE[1]]);
});

test("a card that says it can and can't show it: told before each too", () => {
	// (No program can be made on this one, let alone drawn and read back.)
	const { gl } = cardOf("all");
	assert.isFalse(drawIds(gl));
});

test("one alone is asked for the same way, where the program goes by it", () => {
	const draws = new ManyDraws();
	const { gl, drawn, card } = cardOf("all");
	draws.add(30, 0, 4);
	assert.strictEqual(draws.size, 1);
	draws.draw(gl, gl.UNSIGNED_INT, "known");
	assert.deepEqual(drawn, [THREE[0]]);
	assert.strictEqual(card.messages, 1);
});
