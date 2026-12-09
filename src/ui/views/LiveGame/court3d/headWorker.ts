import {
	headField,
	headMeshes,
	type HeadDeep,
	type HeadTone,
} from "./headGeo.ts";
import { loadSculpt, sculptDeep } from "./headSculpt.ts";
import { loadParts } from "./faceParts.ts";
import { loadCards } from "./hairCards.ts";
import {
	headPlan,
	layersFrom,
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
	const layers = layersFrom(tiles);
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
	const field = headField(layers, tone, kits);
	return field ? headMeshes(field, undefined, cards) : undefined;
};

// THE WORKER'S SIDE (see src/heads): each head built as it is asked for, and
// handed back.
export const serveHeads = () => {
	const post = (told: Told, transfer: ArrayBuffer[] = []) => {
		self.postMessage(told, { transfer });
	};
	self.onmessage = async (e: MessageEvent<Ask>) => {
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
let worker: Worker | undefined;
let ready = false;
// None to be had: everything here, on the page.
let broken = typeof Worker === "undefined";
let next = 1;
// Asked for before it said it was ready (sent then), and sent.
let queued: Waiting[] = [];
const out = new Map<number, Waiting>();
let idle: ReturnType<typeof setTimeout> | undefined;

const send = (w: Waiting) => {
	out.set(w.ask.n, w);
	worker!.postMessage(
		w.ask,
		"tiles" in w.ask
			? w.ask.tiles.flatMap((t) =>
					t?.buffer instanceof ArrayBuffer ? [t.buffer] : [],
				)
			: [],
	);
};
const letGo = () => {
	worker?.terminate();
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
	try {
		worker = new Worker(
			__NODE_ENV === "production"
				? `/gen/heads-${window.bbgmVersion}.js`
				: "/gen/heads.js",
			{ type: "module" },
		);
	} catch {
		fail();
		return;
	}
	worker.onerror = () => {
		fail();
	};
	worker.onmessage = (e: MessageEvent<Told>) => {
		const told = e.data;
		if ("ready" in told) {
			ready = true;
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
	})).then((told) => told.deep);
