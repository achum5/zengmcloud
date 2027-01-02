// THE LEARNED ENGINE'S WEIGHTS, FETCHED ONCE (public/img/possessions/engine.bin
// - see nets.ts) where the game is staged, before the first part that wants
// them (see stageCourt.ts).

import type { StageInput } from "../director.ts";
import { type Nets, parseNets } from "./nets.ts";
import { holdSize, sizeOf } from "../held.ts";
import { isWhole, openWhole, type Whole } from "./whole.ts";
import type { playLearned } from "./engine.ts";

export const ENGINE_URL = "/img/possessions/engine.bin?v=1";

// THE WHOLE POSSESSION AT ONCE (whole.ts), in the engine's place since its plays
// beat the engine's own (2027-01-01). Off, the engine's are back.
export const WHOLE_ON: boolean = true;
export const WHOLE_URL = "/img/possessions/whole.bin?v=11";
const PLAIN_URL = "/img/possessions/whole-plain.wasm?v=10";
// (Either of them, whichever plays: never both held. The engine's own plays come
// with its weights, and not before: they and the tables they go by are 900 KB
// of script, more than a quarter of all a builder loads - and everything that
// draws a game had them too, with nobody there ever to play one.)
export type Plays = Nets & { play: typeof playLearned };
export type Engine = Plays | Whole;
export const openPlays = async (file: ArrayBuffer): Promise<Plays> => {
	const { playLearned } = await import("./engine.ts");
	return { ...parseNets(file), play: playLearned };
};

let loading: Promise<Engine> | undefined;
let loaded: Engine | undefined;
// (A dropped connection, a server that stumbled: tried again a moment later,
// and again - the warm-ups up meanwhile.)
const RETRY_MS = [1000, 3000];
const fetched = async (url: string) => {
	const r = await fetch(url);
	if (!r.ok) {
		throw new Error(`possession engine: ${r.status}`);
	}
	return r.arrayBuffer();
};
const fetchNets = async (): Promise<Engine> => {
	let last: unknown;
	for (let k = 0; k <= RETRY_MS.length; k++) {
		if (k > 0) {
			await new Promise((resolve) => setTimeout(resolve, RETRY_MS[k - 1]));
		}
		try {
			const got = WHOLE_ON
				? await openWhole(await fetched(WHOLE_URL), () => fetched(PLAIN_URL))
				: await openPlays(await fetched(ENGINE_URL));
			// (Counted while it is held: see held.ts.)
			holdSize(
				"data",
				got,
				isWhole(got) ? got.bytes : sizeOf(got) + (got.mover.out.k?.bytes ?? 0),
			);
			loaded = got;
			return loaded;
		} catch (error) {
			last = error;
		}
	}
	throw last;
};
export const loadNets = (): Promise<Engine> => {
	loading ??= fetchNets().catch((error: unknown) => {
		// (Not to be had: tried again the next time it is asked for.)
		loading = undefined;
		throw error;
	});
	return loading;
};
// The weights, if they are in yet.
export const netsNow = (): Engine | undefined => loaded;
// (For tests and tools: the weights as given.)
export const setNets = (nets: Engine | undefined) => {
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
