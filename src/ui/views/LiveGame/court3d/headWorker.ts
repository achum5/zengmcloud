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
import type { HeadDeep } from "./headGeo.ts";
import type { HeadAsk } from "./faceLayers.ts";
import { headOf } from "./headMake.ts";

// HIS HEAD WITH DEPTH MADE OFF THE PAGE'S THREAD, all of it (see headMake.ts):
// a tenth of a second a whole head on a laptop, several times that on a
// phone, a few dozen heads as a game comes on. So it is done in a worker of
// its own (src/heads), a head at a time; and here, on the page, only where
// that worker cannot be had (its script would not load, no workers at all -
// a test).

type Ask = { n: number; ask: HeadAsk };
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
		const { n, ask } = e.data;
		let deep: HeadDeep | undefined;
		try {
			deep = await headOf(ask);
		} catch {
			deep = undefined;
		}
		post({ n, deep }, deep ? [...buffersIn(deep)] : []);
	};
	post({ ready: true });
};

// THE PAGE'S SIDE.
// (Let go of after so long with nothing to make: a phone's memory - its
// 25 to 60 MB counted with the page's, the game's first minute the page's
// fullest. A phone's whole heads, a rest after each - see faces.ts
// HEAD_GAP_MS - come well inside it. And once whoever asks says there are no
// more - see headsDone - only so long as it takes the next set to be asked
// for: the game's builder starts up as its first heads are in.)
const IDLE_MS = 3_000;
const DONE_MS = 400;
type Waiting = {
	ask: Ask;
	resolve: (deep: HeadDeep | undefined) => void;
};
// THE LINE TO THE WORKER: one the page starts (see src/heads), or - the
// court on a thread of its own - a channel to one the page starts for it
// (see courtThread.ts: a worker started from a worker is not to be counted
// on - in Safari on Alex's iPhone, 12-14, the court there made no head at
// all).
type HeadsLine = {
	post: (ask: Ask) => void;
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
		post: (ask) => {
			w.postMessage(ask);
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
	worker!.post(w.ask);
};
const letGo = () => {
	clearTimeout(readyTimer);
	readyTimer = undefined;
	worker?.end();
	worker = undefined;
	ready = false;
};
const restIdle = (ms = IDLE_MS) => {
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
				}, ms)
			: undefined;
};
export const headsDone = () => {
	restIdle(DONE_MS);
};
const hereFor = ({ ask, resolve }: Waiting) => {
	headOf(ask.ask).then(resolve, () => {
		resolve(undefined);
	});
};
// (It would not load, or fell over: what was waiting on it done here.)
const fail = () => {
	broken = true;
	letGo();
	const waiting = [...out.values(), ...queued];
	out.clear();
	queued = [];
	for (const w of waiting) {
		hereFor(w);
	}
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
			w?.resolve(told.deep);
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

// His head, from his face and all else that makes it (see faceLayers.ts
// HeadAsk) - none if it could not be made.
export const buildHead = (ask: HeadAsk): Promise<HeadDeep | undefined> =>
	new Promise<HeadDeep | undefined>((resolve) => {
		const w: Waiting = { ask: { n: next++, ask }, resolve };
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
	}).then((deep) => {
		// (Counted while the page holds it - till it is on the card, as a
		// rule, and its page copy let go of: see held.ts, gpu/heads3d.ts
		// letGoOfPage.)
		if (deep) {
			holdSize("heads", deep, sizeOf(deep), deep);
		}
		return deep;
	});
