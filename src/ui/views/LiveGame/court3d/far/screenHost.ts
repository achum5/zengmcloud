import type { PicCanvas } from "../canvases.ts";
import { meterHere } from "../gpu/setting.ts";
import { workerDown, workerUp } from "../held.ts";
import { workerScript } from "../here.ts";
import { goesOut } from "../oneAtATime.ts";
import { logLine, logLineAt } from "../runLog.ts";
import { COURT_SHOWS, type Probed } from "../threadProbe.ts";
import type { CourtSays } from "../wall.ts";
import type { CardHere } from "./cardWire.ts";
import { showFrames } from "./onScreen.ts";
import { pageTurns, watchTurns } from "./screenTurns.ts";
import type { FromShows, Opens, ToShows } from "./screenWire.ts";
import { makeWhyLate } from "./whyLate.ts";

// WHO SHOWS THE COURT'S FRAMES (see onScreen.ts): a thread that does nothing
// else (see screenThread.ts), where it can have the card - or the page.
//
// (By hand, to compare: localStorage court3dShows "page": the page.)
const SHOWS_KEY = "court3dShows";
const PROBED_BY_MS = 5000;
// (Given the canvas, its card not up by then - of the time the page is there
// to hear of it: given up on.)
const HERE_BY_MS = 5000;
const HERE_LOOKED_MS = 250;
const LOG_EVERY_MS = 10_000;
// (Told to stop: put down by then, whatever it says.)
const OUT_MS = 1000;

const spawn = () => {
	const w = new Worker(workerScript("court"), {
		type: "module",
		name: COURT_SHOWS,
	});
	workerUp(w, "shows");
	return w;
};
const down = (w: Worker) => {
	workerDown(w);
	w.terminate();
};

// (Asked once a visit - the worker asked kept for the first court after.)
let spare: Worker | undefined;
let probed: Promise<boolean> | undefined;
let can = false;
export const screenThreadHere = (): Promise<boolean> => {
	probed ??= new Promise<boolean>((resolve) => {
		let set: string | null = null;
		try {
			set = localStorage.getItem(SHOWS_KEY);
		} catch {
			// (Not told, then.)
		}
		if (set === "page") {
			logLine("the page shows its frames, as this device asks");
			resolve(false);
			return;
		}
		let w: Worker;
		try {
			w = spawn();
		} catch {
			resolve(false);
			return;
		}
		const done = (p: Probed) => {
			clearTimeout(late);
			w.onmessage = null;
			w.onerror = null;
			can = p.ok;
			logLine(
				p.ok
					? "its frames shown by a thread of their own"
					: `the page shows its frames here: ${p.why}`,
			);
			if (p.ok) {
				spare = w;
			} else {
				down(w);
			}
			resolve(p.ok);
		};
		const late = setTimeout(() => {
			done({ ok: false, why: "no answer from its worker" });
		}, PROBED_BY_MS);
		w.onmessage = (e: MessageEvent<FromShows>) => {
			if (e.data.t === "probed") {
				done(e.data.probed);
			}
		};
		w.onerror = () => {
			done({ ok: false, why: "its worker would not start" });
		};
		w.postMessage({ t: "probe" } satisfies ToShows);
	});
	return probed;
};

// (Not wanted after all: no court on a thread of its own here.)
export const noScreenThread = () => {
	if (spare) {
		down(spare);
		spare = undefined;
	}
};

// (Whether it is that shows them, or the page.)
export const screenApart = () => can;

export type Showing = { stop: () => void };
// ITS CARD UP BEFORE THERE IS A CANVAS TO SHOW IT ON (see courtHost.ts A COURT
// ON ITS WAY), on a line to the court's thread of their own: this end's thread,
// and that thread's end of the line. (Only where what it draws is handed over
// whole - see nearCard.ts: any other's card is its canvas's.)
export type ScreenComing = { w: Worker; frames: MessagePort };
export const screenComing = (
	forced: boolean,
	broke: (why: string) => void,
): ScreenComing | undefined => {
	if (!can || !copies()) {
		return undefined;
	}
	const w = spare ?? spawn();
	spare = undefined;
	w.onerror = (e) => {
		e.preventDefault?.();
		broke(`its frames' thread: ${e.message || "an error"}`);
	};
	w.onmessage = (e: MessageEvent<FromShows>) => {
		if (e.data.t === "broke") {
			broke(`its frames' thread: ${e.data.why}`);
		}
	};
	const { port1, port2 } = new MessageChannel();
	w.postMessage({ t: "coming", as: opensOf(port1, forced) } satisfies ToShows, [
		port1,
	]);
	return { w, frames: port2 };
};
// (Not wanted after all.)
export const screenNotComing = ({ w, frames }: ScreenComing) => {
	w.onerror = null;
	w.onmessage = null;
	frames.close();
	down(w);
};
const opensOf = (frames: MessagePort, forced: boolean): Opens => ({
	frames,
	forced,
	swaps: copies(),
	looked: meterHere(),
	origin: performance.timeOrigin,
});

type Shown = {
	// (Whoever shows them's end of the line they come on - or, its card up
	// already, who does.)
	frames: MessagePort | ScreenComing;
	forced: boolean;
	// The card they are shown with, as it is made.
	here: (card: CardHere) => void;
	hear: (m: CourtSays) => void;
	// (`again`: worth another go, shown by the page.)
	broke: (why: string, again: boolean) => void;
};

// (Safari's engine, every browser's on an iPhone: see nearCard.ts, HANDED OVER
// WHOLE.)
const copies = () => navigator.vendor.startsWith("Apple");

export const openScreen = (canvas: HTMLCanvasElement, how: Shown): Showing => {
	const { frames } = how;
	return can || !(frames instanceof MessagePort)
		? onThread(canvas, how)
		: onPage(canvas, { ...how, frames });
};

const onPage = (
	canvas: PicCanvas,
	{ frames, forced, here, hear, broke }: Shown & { frames: MessagePort },
): Showing => {
	const onScreen = showFrames(canvas, frames, {
		forced,
		looked: meterHere(),
		turns: pageTurns(),
		clock: () => performance.now(),
		...(meterHere() ? { looks: makeWhyLate() } : {}),
		where: "the page",
		hear,
		broke: (why) => {
			broke(why, false);
		},
	});
	if (onScreen) {
		here(onScreen.here);
	} else {
		broke("no card", false);
	}
	return {
		stop: () => {
			onScreen?.stop();
			frames.close();
		},
	};
};

const onThread = (
	canvas: HTMLCanvasElement,
	{ frames, forced, here, hear, broke }: Shown,
): Showing => {
	const coming = frames instanceof MessagePort ? undefined : frames;
	const w = coming?.w ?? spare ?? spawn();
	if (!coming) {
		spare = undefined;
	}
	let gone = false;
	let waited = 0;
	const waiting = setInterval(() => {
		waited += document.hidden ? 0 : HERE_LOOKED_MS;
		if (waited >= HERE_BY_MS) {
			failed("no word from it");
		}
	}, HERE_LOOKED_MS);
	const failed = (why: string) => {
		clearInterval(waiting);
		if (!gone) {
			can = false;
			logLine(`the thread that shows its frames gave up (${why}): the page`);
			broke(why, true);
		}
	};
	const line = new MessageChannel();
	const say = (m: ToShows) => {
		line.port1.postMessage(m);
	};
	line.port1.onmessage = (e: MessageEvent<FromShows>) => {
		const m = e.data;
		if (gone && m.t !== "log") {
			return;
		}
		switch (m.t) {
			case "here":
				clearInterval(waiting);
				here(m.card);
				return;
			case "says":
				for (const said of m.says) {
					hear(said);
				}
				return;
			case "log":
				logLineAt(m.at, m.text);
				return;
			case "broke":
				failed(m.why);
				return;
			case "probed":
			case "stopped":
				return;
		}
	};
	w.onerror = (e) => {
		e.preventDefault?.();
		failed(`its worker: ${e.message || "an error"}`);
	};
	// (Before it has its line: the worker's own way.)
	w.onmessage = (e: MessageEvent<FromShows>) => {
		if (e.data.t === "broke") {
			failed(e.data.why);
		}
	};
	const off = canvas.transferControlToOffscreen();
	w.postMessage(
		{
			t: "show",
			canvas: off,
			line: line.port2,
			as: frames instanceof MessagePort ? opensOf(frames, forced) : undefined,
		} satisfies ToShows,
		frames instanceof MessagePort
			? [off, frames, line.port2]
			: [off, line.port2],
	);
	// THE SCREEN'S TURNS, seen here, its word given of each - and, where the
	// frame rate is looked at, how many of them the page came late to: those are
	// begun without it.
	const looks = meterHere() ? makeWhyLate() : undefined;
	let toldAt = performance.now();
	const unwatch = watchTurns(
		(m) => {
			w.postMessage({ t: "turn", m } satisfies ToShows);
		},
		looks &&
			((now, on, late, every) => {
				const by = late + Math.max(0, on - 1) * every;
				looks.turn(by > every * PAGE_LATE, by, false);
				if (now - toldAt > LOG_EVERY_MS) {
					toldAt = now;
					const t = looks.told();
					logLine(
						`the page's own turns, nothing shown in them: ${t.onTime} on time, ${t.late} late${t.why}`,
					);
				}
			}),
	);
	return {
		stop: () => {
			gone = true;
			clearInterval(waiting);
			unwatch();
			looks?.stop();
			say({ t: "stop" });
			w.onerror = null;
			// (A moment for it to let go of the card.)
			const out = goesOut(() => {
				w.onmessage = null;
				line.port1.close();
				down(w);
			}, OUT_MS);
			w.onmessage = (e: MessageEvent<FromShows>) => {
				if (e.data.t === "stopped") {
					out();
				}
			};
		},
	};
};
// (Of a turn: that late, or more.)
const PAGE_LATE = 0.4;
