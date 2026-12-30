import { assert, test } from "vitest";
import { barnDeckFor } from "./bowlData.ts";
import { atBenchHeight } from "./courtsideLayout.ts";
import { compileCourt } from "./director.ts";
import { evalPlayer } from "./evaluate.ts";
import { withEndsAt } from "./geometry.ts";
import { benchStates } from "./scene.ts";
import { fakeGame } from "./testGame.ts";

test("The Barn keeps the outgoing player continuous across the bench handoff", () => {
	const input = fakeGame("barn1", 5);
	const tl = compileCourt({
		...input,
		season: 2027,
		gid: 123,
		homeLeft: true,
		step: true,
	});
	const deck = barnDeckFor("barn")!;
	const sub = input.events.find(e => e.type === "sub")!;
	const down = tl.sitDowns!.find(sd => sd.pid === sub.pidsOff![0])!;
	const sample = (offset: number) => {
		const t = down.t + offset;
		return withEndsAt(tl, t, () => {
			const playing = input.players
				.map(p => evalPlayer(tl, p.pid, t))
				.filter(p => p.shown);
			const bench = benchStates(
				{ tl, roster: input.players, moment: { t } },
				new Set(playing.map(p => p.pid)),
			);
			const active = playing.find(p => p.pid === down.pid);
			const resting = bench.find(p => p.st.pid === down.pid);
			assert.equal(Number(!!active) + Number(!!resting), 1);
			assert.equal(!!active, offset < 0);
			return active ?? atBenchHeight(resting!.st, deck);
		});
	};
	const before = sample(-1);
	const arrival = sample(0);
	assert.closeTo(before.x, arrival.x, 0.01);
	assert.closeTo(before.y, arrival.y, 0.01);
	assert.equal(arrival.z, 0);
	let previous = arrival;
	let between = false;
	for (let ms = 20; ms <= 1000; ms += 20) {
		const st = sample(ms);
		assert.isAtMost(st.z, previous.z);
		assert.isAtLeast(st.z, -deck.drop);
		assert.equal(st.y < -deck.side, st.z < 0);
		if (st.z < 0 && st.z > -deck.drop) between = true;
		previous = st;
	}
	assert.isTrue(between);
	assert.equal(previous.z, -deck.drop);
}, 30000);
