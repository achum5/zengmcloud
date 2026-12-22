import { afterAll, assert, beforeAll, test } from "vitest";
import { compileStaged, stopGoing } from "./director.ts";
import { setNets } from "./learned/load.ts";
import { parseNets } from "./learned/nets.ts";
import { partsOf, type Staged } from "./parts.ts";
import { rehearsal } from "./rehearsal.ts";
import { withSpots } from "./shotSpots.ts";
import { startsForPage, startsOf } from "./starts.ts";
import { packedForPage } from "./runs.ts";
import { fakeGame } from "./testGame.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const as = {
	step: true,
	possession: true,
	floor: false,
	learned: true,
	moves: false,
};

beforeAll(async () => {
	const { readFileSync } = await importNode("node:fs");
	const file = readFileSync(
		new URL(
			"../../../../../public/img/possessions/engine.bin",
			import.meta.url,
		),
	);
	setNets(
		parseNets(
			file.buffer.slice(file.byteOffset, file.byteOffset + file.byteLength),
		),
	);
});
afterAll(() => {
	setNets(undefined);
});

// (Packed as it is sent: every number of it, side by side.)
const sent = (tl: Staged) => {
	const starts = startsOf(tl);
	return {
		starts: startsForPage(starts).value,
		tl: packedForPage(tl).value,
	};
};

test("a builder's rehearsal: each piece staged, and a game after it the same as without it", () => {
	const { events, players } = fakeGame("after-rehearsal", 12);
	const parts = partsOf(events);
	const game = () =>
		sent(
			withSpots(
				compileStaged({
					...as,
					events,
					players,
					gid: 5,
					part: parts[0]!,
					last: parts.length === 1,
				}),
			),
		);
	stopGoing();
	const before = structuredClone(game());
	stopGoing();
	for (const piece of rehearsal(as)) {
		const tl = withSpots(compileStaged(piece));
		assert.isAbove(tl.beats.length, 0);
		sent(tl);
	}
	assert.deepEqual(structuredClone(game()), before);
}, 120_000);
