// What the game's worker expects of a browser, for running it in Node: the
// league's database (in memory), a page to talk to (nobody's), and the few data
// files it fetches from its own site.

import "fake-indexeddb/auto";
import { readFile } from "node:fs/promises";
import path from "node:path";

const scope = globalThis as any;
scope.self = scope;
scope.window = scope;
// (Its pictures are the site's.)
scope.location = { origin: process.env.GAME_SITE };

// The page it is a worker of: it answers everything with nothing, as one that
// was only told something does.
let tell: ((event: { data: unknown }) => void) | undefined;
scope.addEventListener = (type: string, listener: typeof tell) => {
	if (type === "message") {
		tell = listener;
	}
};
const QUERY = 0;
const RESPONSE = 1;
scope.postMessage = ([type, id]: [number, unknown]) => {
	if (type === QUERY) {
		queueMicrotask(() => {
			tell?.({ data: [RESPONSE, id, null, undefined] });
		});
	}
};

const DATA_DIR = process.env.GAME_DATA_DIR ?? "data";
// Where the ones an update has brought are.
let elsewhere: ((name: string) => Promise<Uint8Array | undefined>) | undefined;
export const setDataElsewhere = (get: typeof elsewhere) => {
	elsewhere = get;
};
const realFetch = globalThis.fetch;
globalThis.fetch = (async (input: any, init?: any) => {
	if (typeof input === "string" && input.startsWith("/gen/")) {
		const name = path.basename(input);
		const file =
			(await readFile(path.join(DATA_DIR, name)).catch(() => undefined)) ??
			(await elsewhere?.(name));
		return file
			? new Response(file as Uint8Array<ArrayBuffer>)
			: new Response("", { status: 404 });
	}
	return realFetch(input, init);
}) as typeof fetch;
