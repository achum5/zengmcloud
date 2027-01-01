import {
	BLOCK,
	type Kept,
	keepWhole,
	makeFollowed,
	makeKept,
	mostWords,
	putMoved,
	type Views,
} from "./follow.ts";
import { MOVED_WASM } from "./moved.wasm.ts";

// THE COURT'S END OF IT (see follow.ts), four numbers at a time in WebAssembly
// where the browser has it, plainly where it has not - the same words either
// way. Every number of the long lists looked at every frame, most of them to
// find nothing has moved: plainly it was the longest of all the court's thread
// did but the players (half a ms a frame on a computer, 2027-01-01), so it is a
// quarter of that.
export type FollowSums<K> = {
	make: () => K;
	// (As follow.ts's keepWhole and putMoved.)
	keep: (k: K, w: Views, at: number, n: number) => void;
	put: (k: K, list: Float32Array, n: number, w: Views, at: number) => number;
};
export const plainSums: FollowSums<Kept> = {
	make: makeKept,
	keep: keepWhole,
	put: putMoved,
};

// (Where the list as the last frame left it is in the sums' own memory, and in
// steps; how long it may be there, and how much of it is known.)
type Held = { was: number; steps: number; room: number; n: number };
type Code = {
	memory: WebAssembly.Memory;
	room: (bytes: number) => number;
	moved: (
		list: number,
		was: number,
		steps: number,
		n: number,
		known: number,
		out: number,
	) => number;
};

export const quickSums = (): FollowSums<Held> | undefined => {
	let code: Code;
	try {
		code = new WebAssembly.Instance(
			new WebAssembly.Module(
				Uint8Array.from(atob(MOVED_WASM), (x) => x.charCodeAt(0)),
			),
		).exports as unknown as Code;
	} catch {
		return undefined;
	}
	// (Where a list goes in and its words come out, as long as either has had to
	// be; the memory seen as numbers, again each time it has grown.)
	let most = 0;
	let into = 0;
	let out = 0;
	let f = new Float32Array(code.memory.buffer);
	let i = new Int32Array(code.memory.buffer);
	const longer = (n: number) => Math.ceil((n * 1.25) / BLOCK) * BLOCK;
	const ready = (k: Held, n: number) => {
		if (n > most) {
			most = longer(n);
			into = code.room(most * 4);
			out = code.room(mostWords(most) * 4);
		}
		if (n > k.room) {
			const { was, steps } = k;
			const words = k.room;
			k.room = longer(n);
			k.was = code.room(k.room * 4);
			k.steps = code.room(k.room * 4);
			i = new Int32Array(code.memory.buffer);
			i.copyWithin(k.was >> 2, was >> 2, (was >> 2) + words);
			i.copyWithin(k.steps >> 2, steps >> 2, (steps >> 2) + words);
		}
		if (f.buffer !== code.memory.buffer) {
			f = new Float32Array(code.memory.buffer);
			i = new Int32Array(code.memory.buffer);
		}
	};
	return {
		make: () => ({ was: 0, steps: 0, room: 0, n: 0 }),
		keep: (k, w, at, n) => {
			ready(k, n);
			i.set(w.i.subarray(at, at + n), into >> 2);
			// (Nothing known of it: every block of it taken as it is.)
			code.moved(into, k.was, k.steps, n, 0, out);
			k.n = n;
		},
		put: (k, list, n, w, at) => {
			ready(k, n);
			f.set(n === list.length ? list : list.subarray(0, n), into >> 2);
			const words = code.moved(into, k.was, k.steps, n, k.n, out);
			w.i.set(i.subarray(out >> 2, (out >> 2) + words), at);
			k.n = Math.max(k.n, n);
			return at + words;
		},
	};
};

// (Lists followed by one of the two ways, and its sums with them.)
const by = <K>(on: () => boolean, { make, keep, put }: FollowSums<K>) => ({
	followed: makeFollowed(on, make),
	keep,
	put,
});
export const followedBy = (
	on: () => boolean = () => true,
): ReturnType<typeof by<unknown>> => {
	const quick = quickSums();
	return (quick ? by(on, quick) : by(on, plainSums)) as ReturnType<
		typeof by<unknown>
	>;
};
