import { pen2d, svgForCourt } from "./canvases.ts";
import { CARRIERS, carried, carryTest, type Carrier } from "./carry.ts";
import {
	noScreenThread,
	openScreen,
	screenApart,
	screenComing,
	type ScreenComing,
	screenNotComing,
	screenThreadHere,
	type Showing,
} from "./far/screenHost.ts";
import { gpuHere } from "./gpu/setting.ts";
import { coarseHere, pageHere, workerScript } from "./here.ts";
import { qualityTold } from "./quality.ts";
import { pageFontsHere } from "./pictureFonts.ts";
import { memoryShort } from "./memory.ts";
import { goesOut, whenAlone } from "./oneAtATime.ts";
import { logFailed, logLine, logLineAt } from "./runLog.ts";
import { keepParts } from "./stageCourt.ts";
import { partsTeller } from "./threadParts.ts";
import { COURT_DRAWS, type Probed } from "./threadProbe.ts";
import type { FromThread, Handed, ToThread } from "./threadWire.ts";
import type { CourtSays, End, PageSays } from "./wall.ts";
import { pageBeside } from "./far/besides.ts";
import { workerDown, workerSaid, workersUpAs, workerUp } from "./held.ts";
import { glForced } from "./cardAsked.ts";

// THE PAGE'S SIDE OF THE COURT ON A THREAD OF ITS OWN (see courtThread.ts):
// the court's worker asked whether it can draw there (once a page, ahead
// of the first game that wants it - see threadProbe.ts), made there, its
// canvases handed to it - and between the two, what is said each way.

// WHETHER IT IS TO. SEVERAL GAMES UP AT ONCE on a computer, each beside the
// others (`beside` - see SideGames.tsx): there, always, where it can. One
// game takes about half of the time between two frames of the page's one
// thread (a frame of it is 8 to 11 ms on a good computer): four of them on it
// came to 35-45 ms a frame, 8 to 20 uneven frames a second (Alex's Mac,
// 2026-12-23), however evenly they took turns. On a thread each, every game
// has the whole time between two frames to itself, as one alone has - and
// nothing the page does (its own drawing, a part of a game read back) holds
// any of them up.
//
// Any other court: on a phone, always where it can, its frames
// worked out there AHEAD OF THE SCREEN, the card on another thread again, with
// nothing to do but show them (see far/farCard.ts, far/screenHost.ts).
//
// (By hand, for a test: localStorage court3dThreadAs "on": so, on any device
// whose worker finds it can; "force": even where it finds it can't; "own": its
// card there with it, as several have; "off": never, not even several.)
//
// (When how its drawings are going is told: ms after it is opened.)
const DRAWINGS_TOLD_AFTER = [3500, 8500, 20500];
// (Told to stop: put down by then, whatever it says.)
const OUT_MS = 1000;
const THREAD_KEY = "court3dThreadAs";
const threadSetting = (): "on" | "own" | "force" | "off" | undefined => {
	try {
		const v = localStorage.getItem(THREAD_KEY);
		return v === "on" || v === "own" || v === "force" || v === "off"
			? v
			: undefined;
	} catch {
		return undefined;
	}
};

// (What several games' courts need of a computer to have a thread each: a
// processor for each of them, the memory for each to hold a game's things
// of its own - some 300 MB more each than on the page, where they share
// them - and Chrome or a browser made of it, the ones they have been
// seen to draw the same in as on the page.)
const BESIDE_CORES = 4;
const BESIDE_MEMORY_GB = 8;
const besideThreads = (): boolean => {
	if (coarseHere() || typeof navigator === "undefined") {
		return false;
	}
	const nav = navigator as Navigator & {
		deviceMemory?: number;
		userAgentData?: unknown;
	};
	return (
		nav.userAgentData !== undefined &&
		(nav.hardwareConcurrency ?? 0) >= BESIDE_CORES &&
		(nav.deviceMemory ?? BESIDE_MEMORY_GB) >= BESIDE_MEMORY_GB
	);
};

const spawn = () => {
	const w = new Worker(workerScript("court"), {
		type: "module",
		name: COURT_DRAWS,
	});
	// (Counted while it is up: see held.ts.)
	workerUp(w, "court");
	return w;
};

// (The worker asked - kept for the first court made after, not started
// again - and its answer.)
let spare: Worker | undefined;
let probed: Promise<boolean> | undefined;
// (How pixels go to it: see carry.ts.)
let carrier: Carrier = "text";
// (A court there gone wrong this visit: the page's from now on.)
let broken = false;
export const threadBroke = (why: string) => {
	if (!broken) {
		broken = true;
		logLine(`the court's own thread gave up (${why}): the page's court`);
	}
};

// WANTED ON THIS DEVICE, a game on its own (see above).
export const courtThreadAsked = (): boolean => {
	const set = threadSetting();
	return (
		set === "on" ||
		set === "own" ||
		set === "force" ||
		(set !== "off" && coarseHere())
	);
};
// (Its card there with it: several games up at once - or on this device's
// say-so.)
const cardThere = (beside: boolean) =>
	threadSetting() === "own" || (beside && !threadSetting());

// (Its game's parts said it one by one: see stageCourt.ts keepParts.)
keepParts(
	() =>
		!broken &&
		(courtThreadAsked() || (threadSetting() !== "off" && besideThreads())),
);

// Is the game's court to draw on a thread of its own, and can it here? Asked
// of the worker once a visit. (`beside`: it is one of several up - see
// above.)
export const courtThreadHere = (beside = false): Promise<boolean> => {
	if (broken || !gpuHere() || typeof Worker === "undefined") {
		return Promise.resolve(false);
	}
	const set = threadSetting();
	if (
		set === "off" ||
		// (Several games up on a phone: one card, on the page - see
		// severalGames.ts.)
		(!set && !(beside ? besideThreads() : courtThreadAsked()))
	) {
		logLine("the court draws on the page");
		return Promise.resolve(false);
	}
	probed ??= new Promise<boolean>((resolve) => {
		let w: Worker;
		try {
			w = spawn();
		} catch {
			resolve(false);
			return;
		}
		const done = (p: Probed) => {
			w.onmessage = null;
			w.onerror = null;
			const ok = p.ok || set === "force";
			logLine(
				p.ok
					? "the court can draw on its own thread here"
					: ok
						? `the court on its own thread, as this device asks (here: ${p.why})`
						: `the court draws on the page here: ${p.why}`,
			);
			if (ok) {
				spare = w;
			} else {
				workerDown(w);
				w.terminate();
			}
			resolve(ok);
		};
		const came = new Set<Carrier>();
		w.onmessage = (e: MessageEvent<FromThread>) => {
			if (e.data.t === "carried") {
				if (e.data.right) {
					came.add(e.data.how);
				}
			} else if (e.data.t === "probed") {
				// (Pixels carried the first way seen to come right - as text,
				// if none was: text always comes.)
				carrier = CARRIERS.find((how) => came.has(how)) ?? "text";
				if (carrier !== "bytes") {
					logLine(
						`pictures go to the court's thread as ${carrier === "blob" ? "a Blob" : "text"}: ${CARRIERS.filter((how) => !came.has(how)).join(", ")} lost on the way here`,
					);
				}
				done(e.data.probed);
			}
		};
		w.onerror = () => {
			done({ ok: false, why: "its worker would not start" });
		};
		for (const how of CARRIERS) {
			try {
				w.postMessage({ t: "carry", c: carryTest(how) } satisfies ToThread);
			} catch {
				// (Not that way, then.)
			}
		}
		w.postMessage({
			t: "probe",
			as: cardThere(beside) ? "draws" : "ahead",
		} satisfies ToThread);
	});
	if (cardThere(beside)) {
		return probed;
	}
	// (Who is to show its frames, asked meanwhile.)
	const shows = screenThreadHere();
	return probed.then(async (ok) => {
		await shows;
		if (!ok) {
			noScreenThread();
		}
		return ok;
	});
};

// THIS BROWSER'S SETTINGS, for the court there (see threadStore.ts): all
// of them but the log's own and any too big to matter.
const STORE_MOST = 64 * 1024;
const LEFT_OUT = new Set(["court3dLog", "court3dLogNow"]);
const settingsHere = (): Record<string, string> => {
	const had: Record<string, string> = {};
	try {
		for (let i = 0; i < localStorage.length; i++) {
			const key = localStorage.key(i);
			if (key === null || LEFT_OUT.has(key)) {
				continue;
			}
			const value = localStorage.getItem(key);
			if (value !== null && value.length <= STORE_MOST) {
				had[key] = value;
			}
		}
	} catch {
		// (None to be had: the court there with none.)
	}
	const [key, level] = qualityTold();
	had[key] = level;
	return had;
};

// A COURT ON ITS WAY. A phone builds the first part of a game before its court
// is on the page (see buildFirst.ts) - and the court's own start was all still
// to come then, one thing after another: its threads begun, their code loaded,
// the players' body in and what is worked out of it, its card up, every program
// on it made. Three to four seconds, on top of two or three of building, though
// none of it goes by the game and none of it is the page's work (Alex's and
// Ben's iPhones, 12-24 to 12-29). So the threads are begun, and all of that done
// there, while the game is on its way and its builders are at it: a court made
// on them has it (see courtReady.ts).
//
// It holds little so - no game, nobody's shirt, no building -, less than the
// picture that comes after it does. Only on a phone (a computer's court is up at
// once), and not one with no room for a builder beside a picture, or short of
// memory already; never beside another court.
type Coming = { w: Worker; shows: ScreenComing | undefined };
let coming: Coming | undefined;
// (The building of the game to be on it, as soon as that is known - whether
// the thread is there to be told.)
let buildingIs: string | undefined;
export const buildingComing = (key: string): boolean => {
	buildingIs = key;
	coming?.w.postMessage({ t: "building", key } satisfies ToThread);
	return !!coming;
};
// (Who waits for it: put down so long after the last of them doesn't.)
const comingFor = new Set<object>();
const COMING_KEPT_MS = 3000;
const notComing = () => {
	const c = coming;
	coming = undefined;
	if (c) {
		c.w.onmessage = null;
		c.w.onerror = null;
		workerDown(c.w);
		c.w.terminate();
		if (c.shows) {
			screenNotComing(c.shows);
		}
	}
};
export const courtComing = (): (() => void) => {
	if (!coarseHere() || !courtThreadAsked() || cardThere(false)) {
		return () => {};
	}
	const me = {};
	comingFor.add(me);
	void whenAlone()
		.then(() => courtThreadHere())
		.then((ok) => {
			if (
				!ok ||
				coming ||
				!comingFor.has(me) ||
				workersUpAs("court") > (spare ? 1 : 0) ||
				memoryShort()
			) {
				return;
			}
			const w = spare ?? spawn();
			spare = undefined;
			const broke = (why: string) => {
				if (coming === c) {
					logLine(`a court on its way given up: ${why}`);
					notComing();
				}
			};
			const shows = screenComing(glForced(), broke);
			const c: Coming = { w, shows };
			coming = c;
			w.onmessage = (e: MessageEvent<FromThread>) => {
				if (e.data.t === "broke") {
					broke(e.data.why);
				}
			};
			w.onerror = (e) => {
				e.preventDefault?.();
				broke(e.message || "an error");
			};
			w.postMessage(
				{
					t: "coming",
					here: pageHere(),
					store: settingsHere(),
					...(shows ? { frames: shows.frames } : {}),
				} satisfies ToThread,
				shows ? [shows.frames] : [],
			);
			if (buildingIs !== undefined) {
				buildingComing(buildingIs);
			}
		});
	return () => {
		if (comingFor.delete(me)) {
			setTimeout(() => {
				if (comingFor.size === 0) {
					buildingIs = undefined;
					notComing();
				}
			}, COMING_KEPT_MS);
		}
	};
};

// THE COURT THERE, as the page has it: the page's end of the wall to it
// (what the page says to it, what it says), its frames on these canvases, and the way to
// put it down. `broke`: it can't go on there (the page's court instead - or,
// `again`, there once more: only what showed its frames gave up).
export type CourtThread = {
	page: End<PageSays, CourtSays>;
	draw: (
		canvas: HTMLCanvasElement,
		gpuCanvas: HTMLCanvasElement,
		place: string,
	) => void;
	stop: () => void;
};
export const openCourtThread = ({
	paused,
	skips,
	beside,
	broke,
}: {
	beside: boolean;
	paused: boolean;
	skips: number;
	broke: (why: string, again?: boolean) => void;
}): CourtThread => {
	// (Made ready for it: see A COURT ON ITS WAY.)
	if (cardThere(beside)) {
		notComing();
	}
	const ready = coming;
	coming = undefined;
	buildingIs = undefined;
	const w = ready?.w ?? spare ?? spawn();
	if (!ready) {
		spare = undefined;
	}
	let gone = false;
	const sent = new Map<string, number>();
	const count = (m: ToThread) => {
		sent.set(m.t, (sent.get(m.t) ?? 0) + 1);
	};
	// THE WORKER'S OWN WAY: only what makes it (carrying its line) and its
	// canvases.
	const own = (m: ToThread, transfer: Handed[] = []) => {
		if (!gone) {
			count(m);
			w.postMessage(m, { transfer });
		}
	};
	// A LINE OF THEIR OWN, for all else the page says it: on Alex's iPhone
	// (12-14) nothing sent the worker's own way came after its first moments
	// (76 said, 45 heard; no drawing's pixels, no floor), while all of it
	// came by a channel's port.
	const line = new MessageChannel();
	// (And one between it and whoever shows its frames - there already, if its
	// card is up.)
	const frames = ready?.shows ? undefined : new MessageChannel();
	const send = (m: ToThread) => {
		if (!gone) {
			count(m);
			line.port1.postMessage(m);
		}
	};
	// (The game as far as it is staged, each part of it said once.)
	const tellParts = partsTeller(send);
	// (What the page says, as it says it - the home floor's picture as its
	// pixels: see threadWire.ts.)
	const sendSaid = (m: PageSays) => {
		if (m.k === "staged") {
			tellParts(m.tl);
			if (m.tl) {
				return;
			}
		}
		if (m.k === "floor" && m.floor) {
			const { pic, ...rest } = m.floor;
			const { canvas, ...place } = pic;
			let px: Uint8ClampedArray<ArrayBuffer>;
			try {
				px = pen2d(canvas)!.getImageData(
					0,
					0,
					canvas.width,
					canvas.height,
				).data;
			} catch (error) {
				logLine(`floor picture: not handed to the court (${String(error)})`);
				send({ t: "say", m: { k: "floor", floor: undefined } });
				return;
			}
			send({
				t: "floor",
				floor: { ...rest, pic: place },
				px: carried(px, carrier),
				w: canvas.width,
				h: canvas.height,
			});
			return;
		}
		send({ t: "say", m });
	};
	const drawings = { heard: 0, painted: 0, failed: 0 };
	// The workers started for it (see threadWire.ts), till put down.
	const workers = new Map<number, Worker>();
	let hears: ((m: CourtSays) => void) | undefined;
	// Its frames worked out ahead, put on the screen (see far/screenHost.ts).
	let showing: Showing | undefined;
	const endWorker = (n: number) => {
		const started = workers.get(n);
		if (started) {
			workerDown(started);
			started.terminate();
			workers.delete(n);
		}
	};
	w.onmessage = (e: MessageEvent<FromThread>) => {
		const m = e.data;
		switch (m.t) {
			case "out":
				for (const [at, text] of m.log) {
					logLineAt(at, text);
				}
				for (const [key, value] of m.store) {
					try {
						if (value === null) {
							localStorage.removeItem(key);
						} else {
							localStorage.setItem(key, value);
						}
					} catch {
						// (Kept there only.)
					}
				}
				for (const said of m.says) {
					if (said.k === "fail") {
						broke(said.why);
						return;
					}
				}
				for (const said of m.says) {
					hears?.(said);
				}
				return;
			case "beside":
				besideIt.hear(m.m);
				return;
			case "svg": {
				const { n, p } = m;
				drawings.heard += 1;
				svgForCourt(p).then(
					(got) => {
						// (Its pixels copied over - or, at the last, said not
						// painted: never an ask left unanswered.)
						try {
							send({ t: "svg", n, got: carried(got, carrier) });
							drawings.painted += 1;
						} catch (error) {
							drawings.failed += 1;
							logFailed("a drawing copied to the court", error);
							send({ t: "svg", n, failed: String(error) });
						}
					},
					(error) => {
						drawings.failed += 1;
						logFailed("a drawing painted for the court", error);
						send({ t: "svg", n, failed: String(error) });
					},
				);
				return;
			}
			case "worker": {
				const { n, name, port } = m;
				try {
					const started = new Worker(workerScript(name), { type: "module" });
					started.onerror = (e) => {
						e.preventDefault?.();
						send({ t: "workerBroke", n });
					};
					started.postMessage({ port }, [port]);
					workerUp(started, "heads");
					workers.set(n, started);
				} catch {
					send({ t: "workerBroke", n });
				}
				return;
			}
			case "workerEnd":
				endWorker(m.n);
				return;
			case "broke":
				broke(m.why);
				return;
			case "probed":
			case "stopped":
				return;
		}
	};
	w.onmessageerror = () => {
		logFailed("a message from the court's thread read", "unreadable");
	};
	w.onerror = (e) => {
		e.preventDefault?.();
		broke(`its worker: ${e.message || "an error"}`);
	};
	// (How the drawings it asks the page for are going, told a few times
	// early on.)
	for (const after of DRAWINGS_TOLD_AFTER) {
		setTimeout(() => {
			if (!gone) {
				logLine(
					`page: ${drawings.heard} drawings asked of it, ${drawings.painted} handed over, ${drawings.failed} failed; sent ${[...sent].map(([t, n]) => `${t} ${n}`).join(", ")}`,
				);
			}
		}, after);
	}
	own(
		{
			t: "make",
			here: { ...pageHere(), beside },
			fonts: pageFontsHere(),
			store: settingsHere(),
			origin: performance.timeOrigin,
			paused,
			skips,
			line: line.port2,
			...(frames ? { frames: frames.port2 } : {}),
		},
		frames ? [line.port2, frames.port2] : [line.port2],
	);
	const besideIt = pageBeside(
		(m) => {
			send({ t: "beside", m });
		},
		(held) => {
			workerSaid(w, held);
		},
	);
	return {
		page: {
			say: sendSaid,
			hear: (f) => {
				hears = f;
			},
		},
		draw: (canvas, gpuCanvas, place) => {
			if (!cardThere(beside)) {
				// (Its card up already: the court goes on with it now, not once
				// this page has heard of it.)
				if (!frames) {
					send({ t: "ahead", card: undefined, place, apart: true });
				}
				showing = openScreen(gpuCanvas, {
					frames: frames?.port1 ?? ready!.shows!,
					forced: glForced(),
					here: (card) => {
						if (frames) {
							send({ t: "ahead", card, place, apart: screenApart() });
						}
					},
					hear: (said) => {
						hears?.(said);
					},
					broke,
				});
				return;
			}
			const c = canvas.transferControlToOffscreen();
			const g = gpuCanvas.transferControlToOffscreen();
			own({ t: "draw", canvas: c, gpuCanvas: g, place }, [c, g]);
		},
		stop: () => {
			// (Both ways: heard once.)
			send({ t: "stop" });
			own({ t: "stop" });
			gone = true;
			besideIt.stop();
			showing?.stop();
			w.onerror = null;
			// (A moment for it to let go of the card, then put down - all it
			// held with it, and the next court begun: see oneAtATime.ts.)
			const out = goesOut(() => {
				w.onmessage = null;
				line.port1.close();
				workerDown(w);
				w.terminate();
				for (const n of workers.keys()) {
					endWorker(n);
				}
			}, OUT_MS);
			w.onmessage = (e: MessageEvent<FromThread>) => {
				if (e.data.t === "stopped") {
					out();
				}
			};
		},
	};
};
