import { assert, test } from "vitest";
import { getWeightedDrawProbs } from "./weightedDrawProbs.ts";

// Every order the teams could be drawn in, one by one
const bruteForce = (balls: number[], numToPick: number) => {
	const probs = balls.map(() => new Array<number>(balls.length).fill(0));
	const visit = (drawn: number[], prob: number) => {
		const left = balls.map((_, i) => i).filter((i) => !drawn.includes(i));
		const total = Math.sumPrecise(left.map((i) => balls[i]!));
		if (drawn.length === numToPick || total === 0) {
			for (const [pick, i] of [...drawn, ...left].entries()) {
				probs[i]![pick]! += prob;
			}
			return;
		}
		for (const i of left) {
			if (balls[i]! > 0) {
				visit([...drawn, i], (prob * balls[i]!) / total);
			}
		}
	};
	visit([], 1);
	return probs;
};

const cases: { name: string; balls: number[]; numToPick: number }[] = [
	{
		name: "every team with its own number of balls, in no order",
		balls: [10, 22.5, 11.25, 7, 7.875, 4, 4.5, 1.125, 2],
		numToPick: 4,
	},
	{
		name: "every team drawn",
		balls: [3, 1, 2, 5],
		numToPick: 4,
	},
	{
		name: "a tiny chance next to a huge one",
		balls: [100000, 1, 50],
		numToPick: 2,
	},
	{
		name: "teams with no balls",
		balls: [3000, 0, 5000, 0, 0, 1, 700],
		numToPick: 3,
	},
	{
		name: "fewer teams with balls than picks",
		balls: [0, 5, 0, 3, 0],
		numToPick: 4,
	},
	{
		name: "no balls at all",
		balls: [0, 0, 0],
		numToPick: 2,
	},
];
for (const { name, balls, numToPick } of cases) {
	test(name, () => {
		const probs = getWeightedDrawProbs(balls, numToPick);
		const expected = bruteForce(balls, numToPick);
		for (let i = 0; i < balls.length; i++) {
			for (let pick = 0; pick < balls.length; pick++) {
				const prob = expected[i]![pick]!;
				if (prob === 0) {
					assert.isUndefined(probs[i]![pick], `team ${i}, pick ${pick}`);
				} else {
					assert.closeTo(
						probs[i]![pick]!,
						prob,
						1e-12,
						`team ${i}, pick ${pick}`,
					);
				}
			}
		}
	});
}
