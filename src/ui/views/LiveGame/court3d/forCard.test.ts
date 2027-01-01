import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { onTheCard, putByOnCard, toHand } from "./forCard.ts";

// WHAT IS KEPT FOR ANOTHER CARD, put by once it is on one, and the same again
// when it is asked for.
class Store {
	bytes: number[];
	constructor(of: Uint8Array[]) {
		this.bytes = of.flatMap((a) => [
			...new Uint8Array(a.buffer, a.byteOffset, a.byteLength),
		]);
	}
}
let reads = 0;
class Reader {
	readAsArrayBuffer(b: Store) {
		reads += 1;
		return Uint8Array.from(b.bytes).buffer;
	}
}
const building = () => ({
	points: 3,
	pos: Int16Array.of(1, -2, 3),
	lightMat: Uint8Array.of(9, 8, 7, 6, 5),
	lm: undefined as Uint16Array | undefined,
	index: Uint32Array.of(70_000, 1, 2),
	seat: Int16Array.of(4),
});
const NAMES = ["pos", "lightMat", "lm", "index"] as const;

describe("3D: what is kept for another card", () => {
	let now = 0;
	beforeEach(() => {
		reads = 0;
		vi.stubGlobal("Blob", Store);
		vi.stubGlobal("FileReaderSync", Reader);
		vi.spyOn(performance, "now").mockImplementation(() => now);
	});
	afterEach(() => {
		vi.restoreAllMocks();
		vi.unstubAllGlobals();
	});

	test("put by a while after it is on the card, and there again once asked for", () => {
		const bowl = building();
		onTheCard(bowl, NAMES);
		now += 5000;
		putByOnCard();
		assert.deepEqual(bowl, building());
		now += 5000;
		putByOnCard();
		assert.lengthOf(bowl.pos, 0);
		// (Of the same kind still: what is drawn goes by it.)
		assert.instanceOf(bowl.index, Uint32Array);
		assert.lengthOf(bowl.index, 0);
		assert.deepEqual(bowl.seat, building().seat);

		assert.deepEqual(toHand(bowl), building());
		assert.deepEqual(toHand(bowl), building());
		assert.strictEqual(reads, 1);
		now += 9000;
		putByOnCard();
		assert.lengthOf(bowl.index, 0);
		assert.deepEqual(toHand(bowl), building());
	});

	test("nowhere to put it by (the page's own court): as it was", () => {
		vi.stubGlobal("FileReaderSync", undefined);
		const bowl = building();
		onTheCard(bowl, NAMES);
		now += 60_000;
		putByOnCard();
		assert.deepEqual(toHand(bowl), building());
	});
});
