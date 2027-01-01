import { assert, describe, test } from "vitest";
import { leatherRgb, realBallOf } from "./realBall.ts";
import { realBallsSchema } from "./realBallSchema.ts";
import { splitRealTeamInfo } from "./realTeamLooks.ts";

const LINK = (n: number) => `https://example.com/ball/${n}.png`;

describe("real game balls in Real Team Info", () => {
	test("kept apart from the teams, and checked", () => {
		const { teams, ball } = splitRealTeamInfo({
			BOS: {},
			ball: { "1984": { print: LINK(1), leather: "#a0522a" } },
		});
		assert.deepStrictEqual(teams, { BOS: {} });
		assert.isTrue(realBallsSchema.safeParse(ball).success);
		assert.isFalse(realBallsSchema.safeParse({ "84": {} }).success);
		assert.isFalse(
			realBallsSchema.safeParse({ "1984": { print: "ball.png" } }).success,
		);
		assert.isFalse(
			realBallsSchema.safeParse({ "1984": { leather: "orange" } }).success,
		);
		assert.isFalse(
			realBallsSchema.safeParse({ "1984": { maker: "x" } }).success,
		);
	});

	test("a season's ball holds till the next one listed", () => {
		const balls = realBallsSchema.parse({
			"2022": { print: LINK(3) },
			"1984": { print: LINK(2) },
			"1947": { print: LINK(1), leather: "#683e26" },
		});
		assert.strictEqual(realBallOf(balls, 1946), undefined);
		assert.strictEqual(realBallOf(balls, 1947)?.print, LINK(1));
		assert.strictEqual(realBallOf(balls, 1983)?.print, LINK(1));
		assert.strictEqual(realBallOf(balls, 1984)?.print, LINK(2));
		assert.strictEqual(realBallOf(balls, 2021)?.print, LINK(2));
		assert.strictEqual(realBallOf(balls, 2030)?.print, LINK(3));
		assert.strictEqual(realBallOf(undefined, 2030), undefined);
		assert.deepStrictEqual(leatherRgb("#683e26"), [104, 62, 38]);
		assert.strictEqual(leatherRgb(undefined), undefined);
	});
});
