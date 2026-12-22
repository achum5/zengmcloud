// THE LEARNED ENGINE'S WEIGHTS, FETCHED ONCE (public/img/possessions/engine.bin
// - see nets.ts) where the game is staged, before the first part that wants
// them (see stageCourt.ts).

import type { StageInput } from "../director.ts";
import { type Nets, parseNets } from "./nets.ts";
import { holdSize, sizeOf } from "../held.ts";

export const ENGINE_URL = "/img/possessions/engine.bin?v=1";

let loading: Promise<Nets> | undefined;
let loaded: Nets | undefined;
// (A dropped connection, a server that stumbled: tried again a moment later,
// and again - the warm-ups up meanwhile.)
const RETRY_MS = [1000, 3000];
const fetchNets = async (): Promise<Nets> => {
	let last: unknown;
	for (let k = 0; k <= RETRY_MS.length; k++) {
		if (k > 0) {
			await new Promise((resolve) => setTimeout(resolve, RETRY_MS[k - 1]));
		}
		try {
			const r = await fetch(ENGINE_URL);
			if (!r.ok) {
				throw new Error(`possession engine: ${r.status}`);
			}
			loaded = parseNets(await r.arrayBuffer());
			// (Counted while it is held: see held.ts.)
			holdSize(
				"data",
				loaded,
				sizeOf(loaded) + (loaded.mover.out.k?.bytes ?? 0),
			);
			return loaded;
		} catch (error) {
			last = error;
		}
	}
	throw last;
};
export const loadNets = (): Promise<Nets> => {
	loading ??= fetchNets().catch((error: unknown) => {
		// (Not to be had: tried again the next time it is asked for.)
		loading = undefined;
		throw error;
	});
	return loading;
};
// The weights, if they are in yet.
export const netsNow = (): Nets | undefined => loaded;
// (For tests and tools: the weights as given.)
export const setNets = (nets: Nets | undefined) => {
	loaded = nets;
	loading = nets ? Promise.resolve(nets) : undefined;
};

// Staged once the weights are in, when the game is to be played by them.
// Not to be had, it is not staged at all: staged without them - the
// director's own plays - it is another game than every other device's (see
// sameMath.ts), each man some 10 ft off from the first possession on.
export const withNetsAsked =
	<T>(compile: (input: StageInput) => T | Promise<T>) =>
	(input: StageInput): T | Promise<T> => {
		if (!input.learned || loaded) {
			return compile(input);
		}
		return loadNets().then(() => compile(input));
	};
