// THE LEARNED ENGINE'S WEIGHTS, FETCHED ONCE (public/img/possessions/engine.bin
// - see nets.ts) where the game is staged, before the first part that wants
// them (see stageCourt.ts).

import type { StageInput } from "../director.ts";
import { type Nets, parseNets } from "./nets.ts";

export const ENGINE_URL = "/img/possessions/engine.bin?v=1";

let loading: Promise<Nets> | undefined;
let loaded: Nets | undefined;
export const loadNets = (): Promise<Nets> => {
	loading ??= fetch(ENGINE_URL)
		.then((r) => {
			if (!r.ok) {
				throw new Error(`possession engine: ${r.status}`);
			}
			return r.arrayBuffer();
		})
		.then((buf) => {
			loaded = parseNets(buf);
			return loaded;
		})
		.catch((error: unknown) => {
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

// Staged once the weights are in, when the game is to be played by them
// (not to be had: staged without - the director's own plays).
export const withNetsAsked =
	<T>(compile: (input: StageInput) => T | Promise<T>) =>
	(input: StageInput): T | Promise<T> => {
		if (!input.learned || loaded) {
			return compile(input);
		}
		return loadNets().then(
			() => compile(input),
			() => compile(input),
		);
	};
