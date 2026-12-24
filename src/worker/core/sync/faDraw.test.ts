import { assert, test } from "vitest";
import { makeSeededRandom } from "../../../common/random.ts";
import { drawFreeAgents, type TeamAfter } from "./faDraw.ts";

// Who a team is after, best first, with his mood toward it; everybody asks 1000.
const team = (
	tid: number,
	wants: [pid: number, mood: number][],
	{ places = 1, money = Infinity }: { places?: number; money?: number } = {},
): TeamAfter => ({
	tid,
	places,
	wants: wants.map(([pid, mood]) => ({ pid, mood, normal: 1000 })),
	pays: (_want, inHand) =>
		(inHand.length + 1) * 1000 <= money ? 1000 : undefined,
});

const winners = (teams: TeamAfter[], random?: () => number) =>
	Object.fromEntries(
		drawFreeAgents(teams, random).map(({ pid, winner }) => [pid, winner]),
	);

test("nobody else after him: he's theirs, as many as there is room and money for", () => {
	const wants: [number, number][] = [
		[1, 0],
		[2, 0],
		[3, 0],
	];
	assert.deepEqual(winners([team(0, wants)]), { 1: 0 });
	assert.deepEqual(winners([team(0, wants, { places: 2 })]), { 1: 0, 2: 0 });
	assert.deepEqual(winners([team(0, wants, { places: 3, money: 1000 })]), {
		1: 0,
	});
	assert.deepEqual(winners([team(0, wants, { places: 0 })]), {});
	assert.deepEqual(winners([]), {});
});

test("each wins as often as its share says, whatever the order", () => {
	const random = makeSeededRandom(1);
	const N = 20_000;
	for (const order of [
		[0, 1, 2],
		[2, 1, 0],
	]) {
		const won = [0, 0, 0];
		for (let i = 0; i < N; i++) {
			// (1.5^0, 1.5^1, 1.5^2.)
			won[
				winners(
					order.map((tid) => team(tid, [[1, tid]])),
					random,
				)[1]!
			]! += 1;
		}
		for (const [tid, share] of [1 / 4.75, 1.5 / 4.75, 2.25 / 4.75].entries()) {
			assert.closeTo(won[tid]! / N, share, 0.015);
		}
	}
});

test("whoever loses goes for their next, also where another team has him", () => {
	const random = makeSeededRandom(2);
	let took = 0;
	for (let i = 0; i < 500; i++) {
		const won = winners(
			[
				team(0, [
					[1, 0],
					[2, 0],
				]),
				team(1, [
					[1, 0],
					[2, 0],
				]),
				team(2, [[2, 0]]),
			],
			random,
		);
		// Everybody there is to get is got, by two teams.
		assert.sameMembers(Object.keys(won), ["1", "2"]);
		assert.notEqual(won[1], won[2]);
		if (won[2] !== 2) {
			took += 1;
		}
	}
	assert.closeTo(took / 500, 0.5, 0.08);
});

test("there's nothing to gain by ranking other than as one wants them", () => {
	const random = makeSeededRandom(3);
	const others = [
		team(1, [
			[1, 2],
			[2, 0],
		]),
		team(2, [
			[2, 1],
			[1, 0],
		]),
	];
	const got = (mine: [number, number][]) => {
		let first = 0;
		let any = 0;
		for (let i = 0; i < 20_000; i++) {
			const won = winners([team(0, mine), ...others], random);
			first += won[1] === 0 ? 1 : 0;
			any += won[1] === 0 || won[2] === 0 ? 1 : 0;
		}
		return [first / 20_000, any / 20_000] as const;
	};
	const [firstAsWanted, anyAsWanted] = got([
		[1, 0],
		[2, 0],
	]);
	const [firstTurned, anyTurned] = got([
		[2, 0],
		[1, 0],
	]);
	assert.isAbove(firstAsWanted, firstTurned);
	assert.closeTo(anyAsWanted, anyTurned, 0.02);
});
