import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { compileStaged, type StageInput } from "./director.ts";
import { bodyOf } from "./poses.ts";
import { goesOn, partsOf, type Staged } from "./parts.ts";
import { momentAt } from "./scene.ts";
import { keepParts, stageCourt, stridesIn } from "./stageCourt.ts";
import { startsOf } from "./starts.ts";
import { fakeGame } from "./testGame.ts";
import { partsHearer } from "./partsHeard.ts";
import { partsTeller, type PartsSaid } from "./threadParts.ts";

// A stand-in for a builder: each part a moment later, its strides after it -
// but one part's, which are not to be had.
class Builder {
	onmessage?: (event: { data: unknown }) => void;
	static without: number | undefined;
	constructor() {
		setTimeout(() => this.onmessage?.({ data: { ready: true } }), 0);
	}
	postMessage(msg: { id: number; input?: StageInput }) {
		const { input } = msg;
		if (!input) {
			return;
		}
		setTimeout(() => {
			const tl = compileStaged(input);
			this.onmessage?.({
				data: { id: msg.id, timeline: structuredClone(tl), later: true },
			});
			setTimeout(() => {
				this.onmessage?.({
					data: {
						id: msg.id,
						after:
							input.part?.from === Builder.without ? undefined : startsOf(tl),
					},
				});
			}, 5);
		}, 0);
	}
	terminate() {}
}

describe("3D: a game said to a court on a thread of its own", () => {
	beforeEach(() => {
		vi.stubGlobal("Worker", Builder);
	});
	afterEach(() => {
		vi.unstubAllGlobals();
	});
	const { events, players } = fakeGame("thread-parts", 50);
	const input = { events, players, gid: 71, step: false, possession: false };

	// (Built before there was to be a court on a thread: the parts in by then
	// cross as one, each after them alone.)
	test("a game begun before its court: no part of it crosses twice", async () => {
		keepParts(() => false);
		Builder.without = undefined;
		const said: PartsSaid[] = [];
		const tell = partsTeller((m) => said.push(m));
		await new Promise<void>((resolve) => {
			let n = 0;
			const more = (tl: Staged) => {
				n += 1;
				if (n === 2) {
					tell(tl);
					keepParts(() => true);
				} else if (n > 2) {
					tell(tl);
				}
				if (tl.upTo === undefined) {
					resolve();
				}
			};
			void stageCourt({ ...input, gid: 73 }, { more }).then(more);
		});
		assert.lengthOf(said, partsOf(events).length - 1);
		assert.isTrue(said[0]!.again);
		assert.isTrue(said.slice(1).every((m) => !m.again && m.parts.length === 1));
	}, 60_000);

	test("each part crosses once, and the game there is the game here", async () => {
		keepParts(() => true);
		const parts = partsOf(events);
		assert.isAbove(parts.length, 3);
		Builder.without = parts[2]!.from;
		const said: PartsSaid[] = [];
		const there: Staged[] = [];
		const hear = partsHearer((tl) => there.push(tl));
		const tell = partsTeller((m) => {
			const crossed = structuredClone(m);
			said.push(crossed);
			hear(crossed);
		});
		let here!: Staged;
		await new Promise<void>((resolve) => {
			const more = (tl: Staged) => {
				here = tl;
				tell(tl);
				// (Said again, nothing more of it: nothing crosses.)
				tell(tl);
				if (tl.upTo === undefined) {
					resolve();
				}
			};
			void stageCourt(input, { more }).then(more);
		});
		const crossed = said.flatMap((m) => m.parts);
		assert.strictEqual(crossed.length, parts.length);
		// (Each with its strides, but for the one's not to be had.)
		assert.deepEqual(
			crossed.map((part) => part.ball.every((b) => b.faces !== undefined)),
			parts.map((_, k) => k !== 2),
		);
		assert.deepEqual(
			said.flatMap((m) => m.parts.map((_, k) => m.left.includes(k))),
			parts.map((_, k) => k === 2),
		);
		assert.strictEqual(there.length, parts.length);
		for (const tl of there) {
			assert.isTrue(goesOn(there[0]!, tl));
		}

		const last = there.at(-1)!;
		assert.strictEqual(last.end, here.end);
		assert.deepEqual(last.seams, here.seams);
		// (The strides that could not be had: worked out there, in its own time.)
		const mid = (crossed[2]!.from! + crossed[2]!.end) / 2;
		assert.isFalse(stridesIn(last, mid));
		assert.isTrue(stridesIn(last, crossed[1]!.end - 1));
		for (let k = 1; k < 40; k++) {
			const t = (last.end * k) / 40;
			assert.deepEqual(
				momentAt(last, t, players, () => bodyOf()),
				momentAt(here, t, players, () => bodyOf()),
				`at ${t}`,
			);
		}

		// Another game: from its own first part.
		said.length = 0;
		const other = fakeGame("thread-parts-2", 20);
		const next = await stageCourt({ ...input, ...other, gid: 72 });
		tell(undefined);
		tell(next);
		const [first] = said;
		assert.isTrue(first?.again);
		assert.isFalse(goesOn(last, there.at(-1)!));
	}, 120_000);
});
