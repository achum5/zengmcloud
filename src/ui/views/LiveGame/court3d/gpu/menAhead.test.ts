// THE MEN MADE AHEAD, IN WHOSE SPARE MOMENTS (see men.ts menAhead): the
// making kept here, the asker only while it is up - a court gone is never
// called on again, nor kept: the next to ask goes on where it left off.
import { expect, test } from "vitest";
import { loadMesh } from "../meshBody.ts";
import { menAhead, menMadeAhead } from "./men.ts";

type Work = (left: () => number) => void;

// Spare moments asked for, given out by the test: each a few steps long.
const asker = () => {
	const asked: Work[] = [];
	return {
		asked,
		idle: (work: Work) => {
			asked.push(work);
		},
		// (Its next spare moment: `steps` steps of the making.)
		give: (steps: number) => {
			const work = asked.shift();
			let n = 0;
			work?.((): number => (n++ < steps ? 1 : 0));
			return work !== undefined;
		},
	};
};

test("a court gone is never asked again; the next to ask goes on where it left off, and once he is made nobody's moments are kept", async () => {
	await loadMesh();
	expect(menMadeAhead()).toBe(false);

	const a = asker();
	const aUp = new AbortController();
	let done: boolean | undefined;
	void menAhead(a.idle, aUp.signal).then((ok) => {
		done = ok;
	});
	expect(a.asked.length).toBe(1);
	// (A few moments of the first court's.)
	expect(a.give(3)).toBe(true);
	expect(a.give(3)).toBe(true);
	expect(a.asked.length).toBe(1);

	// The first court gone, its moment already asked for still comes - and
	// is the last of its asked for.
	aUp.abort();
	expect(a.give(3)).toBe(true);
	expect(a.asked.length).toBe(0);
	expect(done).toBeUndefined();

	// Asked by another: on from where it was, in its moments alone.
	const b = asker();
	const bUp = new AbortController();
	const going = menAhead(b.idle, bUp.signal);
	expect(b.asked.length).toBe(1);
	let moments = 0;
	while (b.give(500)) {
		moments += 1;
		expect(a.asked.length).toBe(0);
		expect(moments).toBeLessThan(10_000);
	}
	expect(await going).toBe(true);
	expect(done).toBe(true);
	expect(menMadeAhead()).toBe(true);

	// Made: whoever asks after is answered at once, nothing asked of them.
	const c = asker();
	expect(await menAhead(c.idle)).toBe(true);
	expect(c.asked.length).toBe(0);
	// (The second court's going no longer asks it for anything either.)
	bUp.abort();
	expect(b.asked.length).toBe(0);
});
