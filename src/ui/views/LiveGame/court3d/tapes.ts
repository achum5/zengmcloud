import { firebaseConfig } from "../../../../common/firebaseConfig.ts";
import type { CourtInput } from "./director.ts";
import type { CourtPart, Staged } from "./parts.ts";
import { logLine } from "./runLog.ts";
import type { Starts } from "./starts.ts";
import { packAsk, packTape, tapeName, unpackTape } from "./tape.ts";

// THE GAME STAGED ONCE, OFF THE PHONE. Staged here, a game is a second copy
// of the engine running beside the picture, in a worker of the page's own
// (see stageCourt.ts): on an iPhone, 400-600 MB more of what Safari counts
// against the page, a core flat out the better part of a minute a quarter -
// the moment a phone near the end of its memory let go of the page. So each
// part is asked of a server (functions/court.js) that stages it with the
// very same code - every engine stages a game to the same bits (see
// sameMath.ts) - and keeps it as a tape (see tape.ts), and every device
// reads that instead: the game as this device would have staged it, but
// staged by nobody here.
//
// The parts of a game are asked for all at once, side by side on the
// server (one part an instance): the game's start in about the time a phone
// took over its first part, every part after it there by then. Asked for
// again - another device on the same game, the game watched again - each is
// there already. A part the server cannot be had for (this device offline,
// the server down, this page's engine not to be had there), the court
// worker stages it, as ever.

// The engine this page stages with (see tools/build/courtEngine.ts): the
// site's build names it. (None - a development build, a test - no tapes.)
const ENGINE: string = typeof __COURT_ENGINE === "string" ? __COURT_ENGINE : "";
const ASK_URL = `https://us-central1-${firebaseConfig.projectId}.cloudfunctions.net/courtTape`;
const tapeUrl = (name: string) =>
	`https://firebasestorage.googleapis.com/v0/b/${firebaseConfig.storageBucket}/o/${encodeURIComponent(name)}?alt=media`;

// How the server is reached: asked to stage a part (`ask`: the ask's
// bytes, answered with its status and what it said), and a tape read
// (`get`: undefined, not kept yet).
export type TapeServer = {
	engine: string;
	ask: (body: Uint8Array) => Promise<{ status: number; said?: any }>;
	get: (name: string) => Promise<Uint8Array | undefined>;
};

const through = (
	bytes: Uint8Array,
	stream: CompressionStream | DecompressionStream,
) =>
	new Response(
		new Blob([bytes as Uint8Array<ArrayBuffer>]).stream().pipeThrough(stream),
	).arrayBuffer();

// (Not waited on past this: a staging the server took ~30 s over; a tape,
// 1-2 MB.)
const ASK_MS = 180_000;
const GET_MS = 30_000;
const within = (ms: number) =>
	typeof AbortSignal.timeout === "function"
		? AbortSignal.timeout(ms)
		: undefined;

const webServer = (): TapeServer => ({
	engine: ENGINE,
	ask: async (body) => {
		const r = await fetch(`${ASK_URL}?engine=${ENGINE}`, {
			method: "POST",
			headers: { "Content-Type": "application/octet-stream" },
			body: await through(body, new CompressionStream("gzip")),
			signal: within(ASK_MS),
		});
		let said: unknown;
		try {
			said = await r.json();
		} catch {
			// (Nothing said.)
		}
		return { status: r.status, said };
	},
	get: async (name) => {
		const r = await fetch(tapeUrl(name), { signal: within(GET_MS) });
		if (r.status === 404) {
			return undefined;
		}
		if (!r.ok) {
			throw new Error(`tape ${r.status}`);
		}
		return new Uint8Array(
			await through(
				new Uint8Array(await r.arrayBuffer()),
				new DecompressionStream("gzip"),
			),
		);
	},
});

let server: TapeServer | undefined;
// Why tapes are not to be had on this page any more (it says so once).
let off: string | undefined;
// Why the server is not asked any more - tapes kept already still read.
let noAsking: string | undefined;
const turnOff = (why: string) => {
	if (!off) {
		off = why;
		logLine(`tapes: off for this page - ${why}`);
	}
};

// (For tests and tools: another server - undefined, back to the real one.)
export const setTapeServer = (s: TapeServer | undefined) => {
	server = s;
	off = undefined;
	noAsking = undefined;
};

// Whether a game is staged by the server on this page: a build that names
// its engine, a browser that can unzip and hash, and not turned off on this
// device (court3dTapes = "0" in its local storage: staged here, as before).
export const tapesHere = (): boolean => {
	if (off) {
		return false;
	}
	if (server) {
		return true;
	}
	if (
		!ENGINE ||
		typeof fetch === "undefined" ||
		typeof CompressionStream === "undefined" ||
		typeof DecompressionStream === "undefined" ||
		typeof crypto === "undefined" ||
		!crypto.subtle
	) {
		return false;
	}
	try {
		if (localStorage.getItem("court3dTapes") === "0") {
			return false;
		}
	} catch {
		// (No local storage: tapes, then.)
	}
	server = webServer();
	return true;
};

// How long a part's staging is waited on, from when it was asked for (a
// phone took ~30 s over a quarter; a server cold ~25 s), before the court
// worker stages it after all - and its strides, once it is in.
const TL_WAIT_MS = 100_000;
const ST_WAIT_MS = 120_000;
// How often a tape not kept yet is looked for: soon, then less often.
const LOOK_MS = [1500, 1500, 2000, 2000, 3000];

const sleep = (ms: number) =>
	new Promise<void>((resolve) => {
		setTimeout(resolve, ms);
	});
const hex = (b: ArrayBuffer) =>
	Array.from(new Uint8Array(b), (x) => x.toString(16).padStart(2, "0")).join(
		"",
	);

type PartAt = CourtPart & { last: boolean };
type Asked = Promise<"done" | "underway" | "no">;

// A GAME'S PARTS FROM THE SERVER: the game as a tape (`input`) and its name
// (`hash`) worked out once, each part asked for once.
export type TapeGame = {
	// Every part asked for now, side by side - those not kept yet staged.
	askAll: (parts: PartAt[]) => void;
	// A part's staging, once it is in - and its strides, once they are -
	// or undefined: staged here after all. "passed": not wanted any more
	// (`gone` said so while it was waited on).
	part: (
		part: PartAt,
		gone: () => boolean,
	) => Promise<
		{ tl: Staged; starts: Promise<Starts | undefined> } | "passed" | undefined
	>;
};

export const tapeGame = (
	full: CourtInput,
	gid: number | undefined,
): TapeGame | undefined => {
	if (!tapesHere() || full.moves) {
		return undefined;
	}
	const s = server!;
	const named = (async () => {
		const input = packTape(full);
		const hash = hex(
			await crypto.subtle.digest("SHA-256", input as BufferSource),
		);
		return { input, hash };
	})();
	named.catch(() => undefined);
	const asked = new Map<string, Asked>();
	const keyOf = (p: PartAt) => `${p.from}-${p.to}`;

	const ask = (p: PartAt): Asked => {
		const had = asked.get(keyOf(p));
		if (had) {
			return had;
		}
		const a: Asked = (async () => {
			if (noAsking) {
				return "no";
			}
			const { input } = await named;
			const { status, said } = await s.ask(
				packAsk({
					engine: s.engine,
					from: p.from,
					to: p.to,
					last: p.last,
					input,
				}),
			);
			if (status === 200) {
				return "done";
			}
			if (status === 202) {
				return "underway";
			}
			if (status === 409) {
				if (!noAsking) {
					noAsking = `the server has no engine ${s.engine}`;
					logLine(`tapes: not asked for any more - ${noAsking}`);
				}
				return "no";
			}
			logLine(
				`tapes: game ${gid ?? "?"} lines ${p.from}-${p.to} not staged there (${status}${said?.error ? `: ${String(said.error).slice(0, 80)}` : ""})`,
			);
			return "no";
		})().catch((error: unknown) => {
			logLine(
				`tapes: game ${gid ?? "?"} lines ${p.from}-${p.to} could not be asked for (${String(error).slice(0, 80)})`,
			);
			return "no" as const;
		});
		asked.set(keyOf(p), a);
		return a;
	};

	// A tape, once it is kept: looked for till `until`, or `gone`, or the
	// ask says it never will be.
	const look = async (
		name: string,
		p: PartAt,
		until: number,
		gone: () => boolean,
	): Promise<Uint8Array | "passed" | undefined> => {
		let asking: Asked | undefined;
		let answer: "done" | "underway" | "no" | undefined;
		for (let n = 0; ; n++) {
			if (gone()) {
				return "passed";
			}
			// (Said to be kept before this look: it is there, or never will be.)
			const said = answer;
			const got = await s.get(name);
			if (got) {
				return got;
			}
			if (said === "done" || said === "no" || performance.now() > until) {
				return undefined;
			}
			if (!asking) {
				asking = ask(p);
				void asking.then((a) => {
					answer = a;
				});
			}
			// (Looked for again a while on - or as soon as the server says it
			// is kept, or never will be.)
			await Promise.race([
				sleep(LOOK_MS[Math.min(n, LOOK_MS.length - 1)]!),
				asking.then((a) =>
					a === "underway" ? new Promise<void>(() => {}) : undefined,
				),
			]);
		}
	};

	return {
		askAll: (parts) => {
			for (const p of parts) {
				void ask(p);
			}
		},
		part: async (p, gone) => {
			const began = performance.now();
			let hash: string;
			try {
				({ hash } = await named);
			} catch (error) {
				turnOff(`the game could not be named (${String(error).slice(0, 80)})`);
				return undefined;
			}
			const name = (what: "tl" | "st") => tapeName(s.engine, hash, p, what);
			let tlBytes: Uint8Array | "passed" | undefined;
			try {
				tlBytes = await look(name("tl"), p, began + TL_WAIT_MS, gone);
			} catch (error) {
				// (Not read at all - blocked, say: not tried again on this page.)
				turnOff(`a tape could not be read (${String(error).slice(0, 80)})`);
				return undefined;
			}
			if (tlBytes === "passed" || tlBytes === undefined) {
				if (tlBytes === undefined) {
					logLine(
						`tapes: game ${gid ?? "?"} lines ${p.from}-${p.to} not in after ${((performance.now() - began) / 1000).toFixed(1)} s, staged here`,
					);
				}
				return tlBytes;
			}
			let tl: Staged;
			try {
				tl = unpackTape(tlBytes) as Staged;
			} catch (error) {
				logLine(
					`tapes: a part's tape would not read (${String(error).slice(0, 80)})`,
				);
				return undefined;
			}
			const stBegan = performance.now();
			const starts = (async () => {
				const got = await look(
					name("st"),
					p,
					stBegan + ST_WAIT_MS,
					() => false,
				);
				return got instanceof Uint8Array
					? (unpackTape(got) as Starts)
					: undefined;
			})().catch(() => undefined);
			return { tl, starts };
		},
	};
};
