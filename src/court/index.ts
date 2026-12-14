// THE 3D COURT'S OWN WORKER: staging a game off the page, or making the
// players' new pictures for it (see stage.ts) - or, named so (see
// court3d/threadProbe.ts), the court itself drawing the game on a thread of
// its own (see court3d/courtThread.ts). Each loads only what it is to do.
import "../common/polyfills.ts";
import {
	COURT_DRAWS,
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

const post = (m: FromThread, transfer: Handed[] = []) => {
	self.postMessage(m, { transfer });
};

// (What comes in before what is to hear it is loaded: held, then heard in
// the order it came.)
const early: MessageEvent[] = [];
const hold = (e: MessageEvent) => {
	early.push(e);
};
self.addEventListener("message", hold);
const heardEarly = () => {
	self.removeEventListener("message", hold);
	for (const e of early) {
		self.dispatchEvent(
			new MessageEvent("message", { data: e.data, ports: [...e.ports] }),
		);
	}
	early.length = 0;
};

if (self.name === COURT_DRAWS) {
	// THE COURT DRAWING: asked first whether it can here; then made, the
	// device and the settings as the page has them set before anything of
	// it is loaded (some of it goes by them from the moment it is).
	self.removeEventListener("message", hold);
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
				post({ t: "probed", probed: probeHere() });
			});
		} else if (m.t === "make") {
			tellHere(m.here);
			Object.defineProperty(globalThis, "localStorage", {
				configurable: true,
				value: storeFrom(m.store, (key, value) => {
					out.store.push([key, value]);
					out.soon();
				}),
			});
			waiting = [];
			void import("../ui/views/LiveGame/court3d/courtThread.ts").then(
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
	void import("./stage.ts").then(heardEarly);
}
