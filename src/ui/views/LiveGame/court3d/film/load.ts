// THE FILM MEN GO BY (public/img/moves/motion.bin - see library.ts), FETCHED
// ONCE: where a game is staged, before its first part, and on the page.

import type { StageInput } from "../director.ts";
import { holdSize, sizeOf } from "../held.ts";
import { type FilmLib, readFilm } from "./library.ts";

export const FILM_URL = "/img/moves/motion.bin?v=10";

let loading: Promise<FilmLib> | undefined;
let loaded: FilmLib | undefined;
// (A dropped connection, a server that stumbled: tried again a moment later,
// and again.)
const RETRY_MS = [1000, 3000];
const fetchFilm = async (): Promise<FilmLib> => {
	let last: unknown;
	for (let k = 0; k <= RETRY_MS.length; k++) {
		if (k > 0) {
			await new Promise((resolve) => setTimeout(resolve, RETRY_MS[k - 1]));
		}
		try {
			const r = await fetch(FILM_URL);
			if (!r.ok) {
				throw new Error(`film: ${r.status}`);
			}
			// (Gzipped.)
			const bytes = await new Response(
				r.body!.pipeThrough(new DecompressionStream("gzip")),
			).arrayBuffer();
			loaded = readFilm(new Uint8Array(bytes));
			// (Counted while it is held: see held.ts.)
			holdSize("data", loaded, sizeOf(loaded));
			return loaded;
		} catch (error) {
			last = error;
		}
	}
	throw last;
};
export const loadFilm = (): Promise<FilmLib> => {
	loading ??= fetchFilm().catch((error: unknown) => {
		// (Not to be had: tried again the next time it is asked for.)
		loading = undefined;
		throw error;
	});
	return loading;
};
// The film, if it is in yet.
export const filmIn = (): FilmLib | undefined => loaded;
// ... for a game whose men go by it (see setting.ts): in any other they move as
// they did before it, whether it is in or not.
export const filmFor = (tl: { film?: true }): FilmLib | undefined =>
	tl.film ? loaded : undefined;
// WHAT FILM SHOWS BY ITSELF: a man on defence getting round a screen, one set
// for one - his whole body as men who did it on film, arms and all. Laid in the
// game as ever, nothing of its own in the picture (see Act.quiet).
export const byFilm = (
	tl: { film?: true },
	anim: "getOver" | "screen",
): { quiet?: true } => {
	const lib = filmFor(tl);
	return lib && (anim === "getOver" ? lib.guards : lib.screens)
		? { quiet: true }
		: {};
};
// (For tests and tools: the file as it is unzipped - or none.)
export const setFilm = (bytes: Uint8Array | undefined): void => {
	loaded = bytes && readFilm(bytes);
	loading = loaded && Promise.resolve(loaded);
};

// Staged once the film is in: a hand or a hip of his it asks after is where the
// film has it, and one staged without is a hair another game than every other
// device's. Not to be had, one played by the learned engine is not staged at
// all (see learned/load.ts's withNetsAsked).
export const withFilmAsked =
	<T>(compile: (input: StageInput) => T | Promise<T>) =>
	(input: StageInput): T | Promise<T> => {
		if (loaded || !input.film) {
			return compile(input);
		}
		const film = loadFilm();
		return (input.learned ? film : film.catch(() => undefined)).then(() =>
			compile(input),
		);
	};
