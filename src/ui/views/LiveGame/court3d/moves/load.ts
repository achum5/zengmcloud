// THE LIBRARY OF REAL MOVEMENT, FETCHED ONCE (public/img/moves - see
// library.ts's pack, and tools/court3d-mocap): every move, and each the
// other way round after it - the same list, in the same order, on the page
// and where the game is staged (see stage.ts), so a move is the same move
// by its place in either.

import { bankOf, type Bank } from "./match.ts";
import { holdSize, sizeOf } from "../held.ts";
import { mirrorOf, type Move, smoothedOf, unpack } from "./library.ts";

export const LIBRARY_URL = "/img/moves/library.bin?v=2";

// Each move (where he goes smoothed - see smoothedOf) and the same the
// other way round, from the file.
export const libraryOf = (buf: ArrayBuffer): Move[] =>
	unpack(buf).flatMap((raw) => {
		const m = smoothedOf(raw);
		return [m, mirrorOf(m)];
	});

let loading: Promise<Move[]> | undefined;
let loaded: Move[] | undefined;
export const loadLibrary = (): Promise<Move[]> => {
	loading ??= fetch(LIBRARY_URL)
		.then((r) => {
			if (!r.ok) {
				throw new Error(`moves library: ${r.status}`);
			}
			// (Gzipped - see library.ts's pack.)
			return new Response(
				r.body!.pipeThrough(new DecompressionStream("gzip")),
			).arrayBuffer();
		})
		.then((buf) => {
			loaded = libraryOf(buf);
			// (Counted while it is held, here and where games are staged:
			// see held.ts.)
			holdSize("data", loaded, sizeOf(loaded));
			return loaded;
		})
		.catch((error: unknown) => {
			// (Not to be had: tried again the next time it is asked for.)
			loading = undefined;
			throw error;
		});
	return loading;
};
// The library, if it is in yet.
export const libraryNow = (): Move[] | undefined => loaded;
// (For tests and tools: the library as given.)
export const setLibrary = (moves: Move[] | undefined) => {
	loaded = moves;
	loading = moves ? Promise.resolve(moves) : undefined;
	banks = new WeakMap();
};

// Its frames summed up for matching (see match.ts) - once.
let banks = new WeakMap<readonly Move[], Bank>();
export const bankFor = (moves: readonly Move[]): Bank => {
	let b = banks.get(moves);
	if (!b) {
		b = bankOf(moves);
		banks.set(moves, b);
	}
	return b;
};
