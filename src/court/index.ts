// THE 3D COURT'S OWN WORKER: staging a game off the page, or making the
// players' new pictures for it (see stage.ts) - or, named so (see
// court3d/threadProbe.ts), the court itself drawing the game on a thread of
// its own (see court3d/courtThread.ts), or its frames shown as their turn comes
// (see court3d/far/screenThread.ts). Each loads only what it is to do.
import "../common/polyfills.ts";
import {
	COURT_DRAWS,
	COURT_SHOWS,
	probeHere,
} from "../ui/views/LiveGame/court3d/threadProbe.ts";
import { carriedRight } from "../ui/views/LiveGame/court3d/carry.ts";
import { tellHere } from "../ui/views/LiveGame/court3d/here.ts";
import { storeFrom } from "../ui/views/LiveGame/court3d/threadStore.ts";
import type {
	FromThread,
	Handed,
	ToThread,
} from "../ui/views/LiveGame/court3d/threadWire.ts";

type Making = Extract<ToThread, { t: "make" }>;

const post = (m: FromThread, transfer: Handed[] = []) => {
	self.postMessage(m, { transfer });
};

// (What comes in before what is to hear it is loaded: held, then heard in
// the order it came - each once. What is to hear it takes the place of this,
// and has what was held, in the one step (see the end): with both listening
// for even a moment between, one coming just then is heard twice - as a
// builder's first seems to have been on Alex's iPhone, 2026-12-22.)
const early: MessageEvent[] = [];
self.onmessage = (e: MessageEvent) => {
	early.push(e);
};

if (self.name === COURT_DRAWS) {
	// THE COURT DRAWING: asked first whether it can here; then made, the
	// device and the settings as the page has them set before anything of
	// it is loaded (some of it goes by them from the moment it is).
	let heard: ((m: ToThread) => void) | undefined;
	let waiting: ToThread[] | undefined;
	// What it says, gathered and sent the page a frame's worth at a time.
	const out = {
		says: [] as Extract<FromThread, { t: "out" }>["says"],
		log: [] as [number, string][],
		store: [] as [string, string | null][],
		due: false,
		soon: () => {
			if (!out.due) {
				out.due = true;
				queueMicrotask(() => {
					out.due = false;
					const { says, log, store } = out;
					out.says = [];
					out.log = [];
					out.store = [];
					post({ t: "out", says, log, store });
				});
			}
		},
	};
	self.addEventListener("error", (e) => {
		post({ t: "broke", why: String(e.message ?? e) });
	});
	self.addEventListener("unhandledrejection", (e) => {
		post({ t: "broke", why: String(e.reason) });
	});
	self.addEventListener("messageerror", () => {
		out.log.push([
			performance.timeOrigin + performance.now(),
			"a message from the page could not be read here",
		]);
		out.soon();
	});
	const settle = ({ here, store }: Pick<Making, "here" | "store">) => {
		tellHere(here);
		Object.defineProperty(globalThis, "localStorage", {
			configurable: true,
			value: storeFrom(store, (key, value) => {
				out.store.push([key, value]);
				out.soon();
			}),
		});
	};
	const load = () => import("../ui/views/LiveGame/court3d/courtThread.ts");
	// (The tests of the ways pixels can be carried, being read.)
	const carries: Promise<void>[] = [];
	self.onmessage = (e: MessageEvent<ToThread>) => {
		const m = e.data;
		if (heard) {
			heard(m);
		} else if (waiting) {
			waiting.push(m);
		} else if (m.t === "carry") {
			carries.push(
				carriedRight(m.c).then((right) => {
					post({ t: "carried", how: m.c.how, right });
				}),
			);
		} else if (m.t === "probe") {
			// (After the carriers' tests' answers: see carry.ts.)
			void Promise.all(carries).then(() => {
				post({ t: "probed", probed: probeHere(m.as) });
			});
		} else if (m.t === "coming") {
			settle(m);
			load()
				.then(({ getCourtReady }) => getCourtReady(m.frames))
				.catch((error: unknown) => {
					// (Another one, then - unless it is the court already, which
					// looks after itself.)
					if (!heard && !waiting) {
						post({ t: "broke", why: `not made ready: ${String(error)}` });
					}
				});
		} else if (m.t === "building") {
			// (After it is told what device it is on: loading by then.)
			void load().then(({ buildingReady }) => {
				buildingReady(m.key);
			});
		} else if (m.t === "make") {
			settle(m);
			waiting = [];
			void load().then(
				({ serveCourt }) => {
					heard = serveCourt(m, post, out);
					const go = waiting!;
					waiting = undefined;
					for (const w of go) {
						heard(w);
					}
				},
				(error) => {
					post({ t: "broke", why: `not loaded: ${String(error)}` });
				},
			);
		}
	};
} else {
	const serving =
		self.name === COURT_SHOWS
			? import("../ui/views/LiveGame/court3d/far/screenThread.ts").then(
					({ serveScreen }) => serveScreen,
				)
			: import("./stage.ts").then(({ serve }) => serve);
	void serving.then((serve) => {
		serve();
		const hear = self.onmessage!;
		for (const e of early) {
			hear.call(self, e);
		}
		early.length = 0;
	});
}
