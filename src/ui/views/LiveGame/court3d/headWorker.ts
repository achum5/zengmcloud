import { workerScript } from "./here.ts";
import {
	holdSize,
	sizeOf,
	workerDown,
	workerReport,
	workerSaid,
	workerUp,
	type WorkerHeld,
} from "./held.ts";
import { logLine } from "./runLog.ts";
import {
	headField,
	headMeshes,
	HEAD_SMALL,
	type HeadDeep,
	type HeadTone,
} from "./headGeo.ts";
import { loadSculpt, sculptDeep } from "./headSculpt.ts";
import { loadParts } from "./faceParts.ts";
import { loadMan } from "./manHead.ts";
import { loadCards } from "./hairCards.ts";
import { castHead, loadLocks } from "./headCast.ts";
import {
	headPlan,
	layersFrom,
	SMALL_TILE,
	TILE,
	type HeadAsk,
	type HeadPlan,
} from "./faceLayers.ts";

// HIS HEAD WITH DEPTH MADE OFF THE PAGE'S THREAD: his face's drawings
// written (see faceLayers.ts headPlan - faces.js's drawing, without the
// page: see faceSvg.ts), and from their pictures, his shape and its meshes
// (see headGeo.ts). Only the pictures are the page's work (an SVG is made
// a picture only there - see faces.ts); the rest is most of it, and none
// of it is - a tenth of a second a head on a laptop, several times that on
// a phone, a few dozen heads as a game comes on. So it is done in a worker
// of its own (src/heads), a head at a time; and here, on the page, only
// where that worker cannot be had (its script would not load, no workers
// at all - a test).

// (His face's drawings, then his head from their pictures - RGBA, each
// TILE in size; none for a drawing with nothing in it.)
type Tiles = (Uint8ClampedArray | undefined)[];
type Ask =
	| { n: number; plan: HeadAsk }
	| { n: number; tiles: Tiles; tone: HeadTone };
type Told =
	| { ready: true }
	| { n: number; plan: HeadPlan }
	| { n: number; deep?: HeadDeep }
	// (His face would not draw.)
	| { n: number; failed: true };

// The buffers under the arrays in it, each once (to be handed over, not
// copied).
const buffersIn = (o: object, into = new Set<ArrayBuffer>()) => {
	for (const v of Object.values(o)) {
		if (ArrayBuffer.isView(v)) {
			if (v.buffer instanceof ArrayBuffer) {
				into.add(v.buffer);
			}
		} else if (v && typeof v === "object") {
			buffersIn(v, into);
		}
	}
	return into;
};

// (Sculpted, if it is to be and can be - see headSculpt.ts; else his
// drawing blown up.)
const build = async (tiles: Tiles, tone: HeadTone) => {
	const layers = layersFrom(tiles, tone.small ? SMALL_TILE : TILE);
	if (tone.sculpt) {
		const base = await loadSculpt();
		let deep: HeadDeep | undefined;
		try {
			deep = base ? sculptDeep(base, layers, tone) : undefined;
		} catch {
			deep = undefined;
		}
		if (deep) {
			return deep;
		}
	}
	// (A drawn head's parts objects of their own - see faceParts.ts.)
	const kits =
		tone.drawn && tone.parts ? await loadParts(tone.parts) : undefined;
	// (His cut's cards, if it is groomed in them - see hairCards.ts.)
	const cards = await loadCards(tone.grow?.id);
	// (A real man's face under his drawing - see manHead.ts.)
	const man = tone.drawn ? await loadMan() : undefined;
	const field = headField(layers, tone, kits, man);
	if (!field) {
		return;
	}
	if (!tone.small) {
		return headMeshes(field, undefined, cards);
	}
	const deep = headMeshes(field, HEAD_SMALL.cells, cards, HEAD_SMALL.first);
	deep.cast = castHead(deep, await loadLocks());
	return deep;
};

// THE WORKER'S SIDE (see src/heads): each head built as it is asked for, and
// handed back - to the page, or to whoever it is handed a channel to by
// the page (the court on a thread of its own - see courtThread.ts).
type HeadsEnd = {
	postMessage: (
		m: Told & { held?: WorkerHeld },
		how: { transfer: ArrayBuffer[] },
	) => void;
	onmessage: ((e: MessageEvent) => unknown) | null;
};
export const serveHeads = (end: HeadsEnd = self as unknown as HeadsEnd) => {
	const post = (told: Told, transfer: ArrayBuffer[] = []) => {
		// (And what it holds of its own, for the page's log: see held.ts.)
		end.postMessage({ ...told, held: workerReport() }, { transfer });
	};
	end.onmessage = async (e: MessageEvent<Ask | { port: MessagePort }>) => {
		if ("port" in e.data) {
			serveHeads(e.data.port as unknown as HeadsEnd);
			return;
		}
		const ask = e.data;
		if ("plan" in ask) {
			let plan: HeadPlan | undefined;
			try {
				plan = await headPlan(ask.plan);
			} catch {
				plan = undefined;
			}
			post(plan ? { n: ask.n, plan } : { n: ask.n, failed: true });
			return;
		}
		let deep: HeadDeep | undefined;
		try {
			deep = await build(ask.tiles, ask.tone);
		} catch {
			deep = undefined;
		}
		post({ n: ask.n, deep }, deep ? [...buffersIn(deep)] : []);
	};
	post({ ready: true });
};

// THE PAGE'S SIDE.
// (Let go of after so long with nothing to make: a phone's memory - its
// 25 to 60 MB counted with the page's, the game's first minute the page's
// fullest. The crew's heads, asked one at a time, come well inside it.)
const IDLE_MS = 3_000;
type Waiting = {
	ask: Ask;
	// (Done here, on the page, if it cannot be done there.)
	here: () => Promise<unknown>;
	resolve: (told: unknown) => void;
	reject: (e: unknown) => void;
};
// THE LINE TO THE WORKER: one the page starts (see src/heads), or - the
// court on a thread of its own - a channel to one the page starts for it
// (see courtThread.ts: a worker started from a worker is not to be counted
// on - in Safari on Alex's iPhone, 12-14, the court there made no head at
// all).
type HeadsLine = {
	post: (ask: Ask, transfer: ArrayBuffer[]) => void;
	end: () => void;
};
type LineMaker = (hear: (told: Told) => void, failed: () => void) => HeadsLine;
const workerLine: LineMaker = (hear, failed) => {
	const w = new Worker(workerScript("heads"), { type: "module" });
	// (Counted while it is up, with what it says it holds: see held.ts.)
	workerUp(w, "heads");
	w.onerror = () => {
		failed();
	};
	w.onmessage = (e: MessageEvent<Told & { held?: WorkerHeld }>) => {
		workerSaid(w, e.data.held);
		hear(e.data);
	};
	return {
		post: (ask, transfer) => {
			w.postMessage(ask, transfer);
		},
		end: () => {
			workerDown(w);
			w.terminate();
		},
	};
};
let makeLine: LineMaker = workerLine;
export const headsLineBy = (f: LineMaker | undefined) => {
	makeLine = f ?? workerLine;
};
// (Not ready this long after it was started - its script not loaded, or it
// not started at all: what it would have done done here.)
const READY_MS = 15_000;
// (Ready only after this long: said in the log.)
const SLOW_READY_MS = 3000;
let worker: HeadsLine | undefined;
let ready = false;
let readyTimer: ReturnType<typeof setTimeout> | undefined;
// None to be had: everything here, on the page.
let broken = typeof Worker === "undefined";
let next = 1;
// Asked for before it said it was ready (sent then), and sent.
let queued: Waiting[] = [];
const out = new Map<number, Waiting>();
let idle: ReturnType<typeof setTimeout> | undefined;

const send = (w: Waiting) => {
	out.set(w.ask.n, w);
	worker!.post(
		w.ask,
		"tiles" in w.ask
			? w.ask.tiles.flatMap((t) =>
					t?.buffer instanceof ArrayBuffer ? [t.buffer] : [],
				)
			: [],
	);
};
const letGo = () => {
	clearTimeout(readyTimer);
	readyTimer = undefined;
	worker?.end();
	worker = undefined;
	ready = false;
};
const restIdle = () => {
	if (idle !== undefined) {
		clearTimeout(idle);
	}
	idle =
		out.size === 0 && queued.length === 0
			? setTimeout(() => {
					idle = undefined;
					if (out.size === 0 && queued.length === 0) {
						letGo();
					}
				}, IDLE_MS)
			: undefined;
};
const hereFor = (w: Waiting) => {
	w.here().then(w.resolve, w.reject);
};
// (It would not load, or fell over: what was waiting on it done here -
// those it was handed lost with it: a plan done again here, a head left
// flat.)
const fail = () => {
	broken = true;
	letGo();
	for (const w of queued) {
		hereFor(w);
	}
	queued = [];
	for (const w of out.values()) {
		if ("plan" in w.ask) {
			hereFor(w);
		} else {
			w.resolve({});
		}
	}
	out.clear();
};
const spawn = () => {
	const startedAt = performance.now();
	const hear = (told: Told) => {
		if ("ready" in told) {
			clearTimeout(readyTimer);
			readyTimer = undefined;
			ready = true;
			const took = performance.now() - startedAt;
			if (took > SLOW_READY_MS) {
				logLine(`heads' worker ready in ${(took / 1000).toFixed(1)} s`);
			}
			for (const w of queued) {
				send(w);
			}
			queued = [];
		} else {
			const w = out.get(told.n);
			out.delete(told.n);
			if ("failed" in told) {
				w?.reject(new Error("his face would not draw"));
			} else {
				w?.resolve(told);
			}
		}
		restIdle();
	};
	try {
		worker = makeLine(hear, () => {
			logLine("heads' worker fell over: heads made here");
			fail();
		});
	} catch {
		logLine("heads' worker would not start: heads made here");
		fail();
		return;
	}
	readyTimer = setTimeout(() => {
		readyTimer = undefined;
		if (!ready) {
			logLine(
				`heads' worker not ready in ${READY_MS / 1000} s: heads made here`,
			);
			fail();
		}
	}, READY_MS);
};
const asked = <T>(ask: Ask, here: () => Promise<unknown>): Promise<T> =>
	new Promise((resolve, reject) => {
		const w: Waiting = {
			ask,
			here,
			resolve: resolve as (told: unknown) => void,
			reject,
		};
		if (!broken && !worker) {
			spawn();
		}
		if (broken) {
			hereFor(w);
		} else if (ready) {
			send(w);
		} else {
			queued.push(w);
		}
		restIdle();
	});

// His face's drawings and the rest of what makes his head (see headPlan).
export const planHead = (plan: HeadAsk): Promise<HeadPlan> =>
	asked<{ plan: HeadPlan }>({ n: next++, plan }, async () => ({
		plan: await headPlan(plan),
	})).then((told) => told.plan);

// His head, from his drawings' pictures (handed over: not his to use after)
// and the rest of it.
export const buildHeadDeep = (
	tiles: Tiles,
	tone: HeadTone,
): Promise<HeadDeep | undefined> =>
	asked<{ deep?: HeadDeep }>({ n: next++, tiles, tone }, async () => ({
		deep: await build(tiles, tone).catch(() => undefined),
	})).then((told) => {
		// (Counted while the page holds it - till it is on the card, as a
		// rule, and its page copy let go of: see held.ts, gpu/heads3d.ts
		// letGoOfPage.)
		if (told.deep) {
			holdSize("heads", told.deep, sizeOf(told.deep), told.deep);
		}
		return told.deep;
	});
