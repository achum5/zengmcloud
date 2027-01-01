import { pixelsOn, svgBy, type SvgPaint } from "./canvases.ts";
import { uncarried } from "./carry.ts";
import { makeCourt } from "./court.ts";
import { makeScreen } from "./far/aheadOfScreen.ts";
import { type FarCard, makeFarCard, WORDS_GIVEN } from "./far/farCard.ts";
import { type CourtCard, courtCardComing } from "./courtReady.ts";
import { loadFilm } from "./film/load.ts";
import { filmHere } from "./film/setting.ts";
import type { FromScreen, ToScreen } from "./far/screenWire.ts";
import { headsLineBy } from "./headWorker.ts";
import { courtBeside } from "./far/besides.ts";
import { coarseHere, tellHere } from "./here.ts";
import { watchMemory } from "./memory.ts";
import { loadFinishes } from "./moves/finish.ts";
import { declareFonts } from "./pictureFonts.ts";
import { logFailed, logLine, logTo, pageAway } from "./runLog.ts";
import { partsHearer } from "./threadParts.ts";
import type { FromThread, Handed, ToThread } from "./threadWire.ts";
import type { CourtSays, End, PageSays } from "./wall.ts";

// THE COURT ON A THREAD OF ITS OWN: the phone overhaul's step 4 - the court
// (its clock, its moments, its camera, its picture - see court.ts) in a
// worker, drawing on the page's canvases handed to it (OffscreenCanvas), so
// that nothing the page does - its own drawing, React, its clean-ups - holds
// up a frame, and what the court keeps is no part of what the page holds.
// The page (see courtHost.ts) says what it has to say through the wall as
// ever (see wall.ts), and hears the court's says the same - a frame's worth
// in a message. The score bug, the sound, the controls and the play-by-play
// stay on the page's thread.
//
// What only the page can have is asked of it: a drawing in SVG painted (see
// canvases.ts svgPainted), the league's own (see courtLooks.ts asks). The
// device as the page has it (see here.ts), and this browser's settings (a
// worker has no localStorage of its own: those the page had as the court
// was made, the court's own kept written back) - both set before anything
// of the court is loaded here (see src/court).

export { buildingReady, getCourtReady } from "./courtReady.ts";

// THE COURT HERE, made as the page said (`make`): hears the page from now
// on, and says what it says a frame's worth at a time. (`post`: to the page.)
export const serveCourt = (
	make: Extract<ToThread, { t: "make" }>,
	post: (m: FromThread, transfer?: Handed[]) => void,
	out: {
		says: CourtSays[];
		log: [number, string][];
		store: [string, string | null][];
		soon: () => void;
	},
): ((m: ToThread) => void) => {
	// (The page's clock on this one's: see threadWire.ts.)
	const fromPage = make.origin - performance.timeOrigin;
	logTo((at, text) => {
		out.log.push([at, text]);
		out.soon();
	});
	logLine(
		`the court's thread draws it as ${coarseHere() ? "a phone" : "a computer"} does`,
	);
	declareFonts(make.fonts);
	// (The film its men go by, if they do, and their finishes at the rim: the
	// page's own are the page's - see film/load.ts, moves/finish.ts.)
	if (filmHere()) {
		loadFilm().catch(() => undefined);
	}
	loadFinishes().catch(() => undefined);
	// A drawing in SVG: painted by the page, asked of it (see canvases.ts) -
	// its pixels.
	let asked = 0;
	// (How it is going, told in the log a few times early on: see `told`.)
	const drawings = { painted: 0, failed: 0, faces: 0 };
	const asks = new Map<
		number,
		{
			resolve: (got: Uint8ClampedArray<ArrayBuffer>) => void;
			reject: (e: Error) => void;
		}
	>();
	svgBy(
		(p: SvgPaint) =>
			new Promise((resolve, reject) => {
				asked += 1;
				asks.set(asked, { resolve, reject });
				post({ t: "svg", n: asked, p });
			}),
	);
	// The heads' worker (see headWorker.ts): started by the page, a channel
	// to it here.
	let workers = 0;
	const workerBroke = new Map<number, () => void>();
	headsLineBy((hear, failed) => {
		workers += 1;
		const n = workers;
		const line = new MessageChannel();
		line.port1.onmessage = (e) => {
			hear(e.data);
		};
		workerBroke.set(n, failed);
		post({ t: "worker", n, name: "heads", port: line.port2 }, [line.port2]);
		return {
			post: (ask) => {
				line.port1.postMessage(ask);
			},
			end: () => {
				workerBroke.delete(n);
				line.port1.close();
				post({ t: "workerEnd", n });
			},
		};
	});
	// THE COURT'S END OF THE WALL, here: what it says gathered, sent the page
	// a frame's worth at a time - and the times in it put on the page's
	// clock.
	let hears: ((m: PageSays) => void) | undefined;
	// (Said as a frame is worked out ahead of the screen: with it, heard when
	// it is seen - see far/aheadOfScreen.ts.)
	let framed: CourtSays[] | undefined;
	let far: FarCard | undefined;
	// (Its card up already: see courtReady.ts.)
	const ready = courtCardComing();
	const frames = (make.frames ?? ready?.frames)!;
	const screen = ready?.screen ?? makeScreen();
	const court: End<CourtSays, PageSays> = {
		say: (m) => {
			if (m.k === "sound") {
				m = { k: "sound", score: { ...m.score, at: m.score.at - fromPage } };
			}
			if (framed && m.k !== "fail") {
				framed.push(m);
				return;
			}
			out.says.push(m);
			out.soon();
		},
		hear: (f) => {
			hears = f;
		},
	};
	const made = makeCourt({
		court,
		paused: make.paused,
		skips: make.skips,
		scene: { current: undefined },
	});
	// (A heap of its own, told as one: see memory.ts By.)
	const memory = watchMemory("share");
	// (And the page's with it: one tab.)
	const beside = courtBeside((m) => {
		post({ t: "beside", m });
	});
	let stopFrames: (() => void) | undefined;
	let stopLooks: (() => void) | undefined;
	let stopGame: (() => void) | undefined;
	// (What it has heard from the page, of each kind: told with how its
	// drawings are going.)
	const heardOf = new Map<string, number>();
	const lineOf = new Map<string, number>();
	// (The floor's picture taken once.)
	let floorIn = false;
	// The game as far as it is staged, its parts put on it here.
	const hearParts = partsHearer((tl) => {
		hears?.({ k: "staged", tl });
	});
	// Its frames worked out ahead of the screen, on that card.
	const drawsAhead = ({ canvas, card }: CourtCard, place: string) => {
		far = card;
		framed = [];
		stopLooks = made.looks.start();
		stopGame = made.game.start();
		stopFrames = made.frames({
			canvas: { current: new OffscreenCanvas(1, 1) },
			gpuCanvas: { current: canvas },
			place: { current: place },
			cardOnly: true,
			ahead: {
				screen,
				send: (at, gap) => {
					const says = framed ?? [];
					framed = [];
					if (at === undefined || gap === undefined) {
						if (says.length > 0) {
							frames.postMessage({
								t: "says",
								says,
							} satisfies ToScreen);
						}
						return;
					}
					const f = {
						...card.take(),
						at: at - fromPage,
						gap,
						asks: screen.beat.asking !== undefined,
					};
					const over: Handed[] = WORDS_GIVEN ? [f.words] : [];
					for (const x of f.big) {
						if (ArrayBuffer.isView(x)) {
							over.push(x.buffer as ArrayBuffer);
						}
					}
					frames.postMessage({ t: "frame", f, says } satisfies ToScreen, over);
				},
			},
		});
	};
	// (Told to stop both ways - the page's line and the worker's own: once.)
	let stopped = false;
	const hear = (m: ToThread) => {
		if (stopped) {
			return;
		}
		switch (m.t) {
			case "say": {
				const said = m.m;
				switch (said.k) {
					case "controls":
						// (The screen's pixels to the page's, as they are now.)
						tellHere({ dpr: said.c.dpr });
						break;
					case "seen":
						pageAway(said.hidden);
						break;
					case "test":
						hears?.({ k: "test", at: said.at + fromPage });
						return;
				}
				if (said.k === "face") {
					drawings.faces += 1;
				}
				hears?.(said);
				return;
			}
			case "parts":
				hearParts(m);
				return;
			case "ahead": {
				const { place } = m;
				screen.apart = m.apart;
				if (m.card) {
					drawsAhead(
						makeFarCard(m.card, () => screen.ready),
						place,
					);
				} else {
					ready?.take((card) => {
						if (!stopped) {
							drawsAhead(card, place);
						}
					});
				}
				return;
			}
			case "beside":
				beside.hear(m.m);
				return;
			case "draw":
				for (const after of TOLD_AFTER) {
					setTimeout(() => {
						logLine(
							`here: ${drawings.faces} faces heard, ${asked} drawings asked of the page, ${drawings.painted} painted, ${drawings.failed} failed; heard ${[...heardOf].map(([t, n]) => `${t} ${n}`).join(", ")}; on its line ${[...lineOf].map(([t, n]) => `${t} ${n}`).join(", ")}`,
						);
					}, after);
				}
				stopLooks = made.looks.start();
				stopGame = made.game.start();
				stopFrames = made.frames({
					canvas: { current: m.canvas },
					gpuCanvas: { current: m.gpuCanvas },
					place: { current: m.place },
					cardOnly: true,
				});
				return;
			case "floor": {
				if (floorIn) {
					return;
				}
				floorIn = true;
				// The home floor's picture, its pixels on a canvas of this
				// thread's own (once they are out of what carried them).
				const { floor, w, h } = m;
				uncarried(m.px).then(
					(px) => {
						const { canvas } = pixelsOn(px, w, h);
						hears?.({
							k: "floor",
							floor: { ...floor, pic: { ...floor.pic, canvas } },
						});
					},
					(error) => {
						logFailed("the floor's picture carried here", error);
						hears?.({ k: "floor", floor: undefined });
					},
				);
				return;
			}
			case "workerBroke":
				workerBroke.get(m.n)?.();
				workerBroke.delete(m.n);
				return;
			case "svg": {
				const a = asks.get(m.n);
				asks.delete(m.n);
				if (a) {
					if (m.got) {
						drawings.painted += 1;
						uncarried(m.got).then(a.resolve, a.reject);
					} else {
						drawings.failed += 1;
						logFailed("a drawing painted by the page", m.failed);
						a.reject(new Error(m.failed ?? "not painted"));
					}
				}
				return;
			}
			case "stop":
				stopped = true;
				stopFrames?.();
				stopGame?.();
				stopLooks?.();
				beside.stop();
				memory();
				for (const a of asks.values()) {
					a.reject(new Error("the court is gone"));
				}
				asks.clear();
				svgBy(undefined);
				headsLineBy(undefined);
				make.line.close();
				frames.close();
				post({ t: "stopped" });
				return;
			case "probe":
			case "make":
				return;
		}
	};
	// (Its own line from the page: see courtHost.ts `line`.)
	make.line.onmessage = (e: MessageEvent<ToThread>) => {
		lineOf.set(e.data.t, (lineOf.get(e.data.t) ?? 0) + 1);
		hear(e.data);
	};
	// (And from whoever shows its frames: of each frame, and of the card.)
	frames.onmessage = (e: MessageEvent<FromScreen>) => {
		const m = e.data;
		if (stopped) {
			return;
		}
		if (m.t === "screen") {
			screen.hear(m.m, fromPage);
		} else if (m.t === "card" && far) {
			far.hear(m.m);
		} else {
			ready?.hear(m);
		}
	};
	return (m) => {
		heardOf.set(m.t, (heardOf.get(m.t) ?? 0) + 1);
		hear(m);
	};
};

// When how its drawings are going is told (ms after it starts drawing).
const TOLD_AFTER = [3000, 8000, 20000];
