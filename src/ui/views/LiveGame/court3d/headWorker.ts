import {
	headField,
	headMeshes,
	type HeadDeep,
	type HeadLayers,
	type HeadTone,
} from "./headGeo.ts";
import { loadSculpt, sculptDeep } from "./headSculpt.ts";
import { loadParts } from "./faceParts.ts";
import { loadCards } from "./hairCards.ts";

// HIS HEAD WITH DEPTH BUILT OFF THE PAGE'S THREAD. His face's drawing in
// layers is the page's work (faces.js draws in the page - see faces.ts
// loadHeadDeep); his shape from it, and its meshes (see headGeo.ts), are
// not, and are most of it: a tenth of a second a head on a laptop, several
// times that on a phone - each a frame or more the page stood still, a few
// dozen of them as a game comes on. So they are made in a worker of their
// own (src/heads), a head at a time as his layers come; and here, on the
// page, only where that worker cannot be had (its script would not load,
// no workers at all - a test).

type Ask = { n: number; layers: HeadLayers; tone: HeadTone };
type Told = { ready: true } | { n: number; deep?: HeadDeep };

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
const build = async (layers: HeadLayers, tone: HeadTone) => {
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
		const { n, layers, tone } = e.data;
		let deep: HeadDeep | undefined;
		try {
			deep = await build(layers, tone);
		} catch {
			deep = undefined;
		}
		post({ n, deep }, deep ? [...buffersIn(deep)] : []);
	};
	post({ ready: true });
};

// THE PAGE'S SIDE.
// (Let go of after so long with nothing to build: a phone's memory - its
// 25 to 60 MB counted with the page's, the game's first minute the page's
// fullest. The crew's heads, asked one at a time, come well inside it.)
const IDLE_MS = 3_000;
// (Built on the page: how, if not all at once - see faces.ts inTurn.)
type Here = (
	layers: HeadLayers,
	tone: HeadTone,
) => Promise<HeadDeep | undefined>;
type Waiting = {
	ask: Ask;
	here: Here;
	resolve: (deep: HeadDeep | undefined | Promise<HeadDeep | undefined>) => void;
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
	worker!.postMessage(w.ask, [...buffersIn(w.ask.layers)]);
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
// (It would not load, or fell over: what was waiting on it built here -
// those it was handed lost with it, and left flat.)
const fail = () => {
	broken = true;
	letGo();
	for (const w of queued) {
		w.resolve(w.here(w.ask.layers, w.ask.tone).catch(() => undefined));
	}
	queued = [];
	for (const w of out.values()) {
		w.resolve(undefined);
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
			w?.resolve(told.deep);
		}
		restIdle();
	};
};

export const buildHeadDeep = (
	layers: HeadLayers,
	tone: HeadTone,
	here: Here = (l, t) => build(l, t),
): Promise<HeadDeep | undefined> => {
	if (broken) {
		return here(layers, tone);
	}
	return new Promise((resolve) => {
		const w: Waiting = { ask: { n: next++, layers, tone }, here, resolve };
		if (!worker) {
			spawn();
		}
		if (broken) {
			resolve(here(layers, tone));
		} else if (ready) {
			send(w);
		} else {
			queued.push(w);
		}
		restIdle();
	});
};
