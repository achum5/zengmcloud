import { makeCanvas, pen2d, svgBy, type SvgPaint } from "./canvases.ts";
import { makeCourt } from "./court.ts";
import type { FloorSaid } from "./wall.ts";
import { tellHere } from "./here.ts";
import { watchMemory } from "./memory.ts";
import { logTo, pageAway } from "./runLog.ts";
import type { FromThread, ToThread } from "./threadWire.ts";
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

// THE COURT HERE, made as the page said (`make`): hears the page from now
// on, and says what it says a frame's worth at a time. (`post`: to the page.)
export const serveCourt = (
	make: Extract<ToThread, { t: "make" }>,
	post: (
		m: FromThread,
		transfer?: (ImageBitmap | ArrayBuffer | OffscreenCanvas)[],
	) => void,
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
	// A drawing in SVG: painted by the page, asked of it (see canvases.ts).
	let asked = 0;
	const asks = new Map<
		number,
		{ resolve: (got: never) => void; reject: (e: Error) => void }
	>();
	svgBy(
		((p: SvgPaint, px: boolean) =>
			new Promise((resolve, reject) => {
				asked += 1;
				asks.set(asked, { resolve: resolve as (got: never) => void, reject });
				post({ t: "svg", n: asked, p, px });
			})) as Parameters<typeof svgBy>[0],
	);
	// THE COURT'S END OF THE WALL, here: what it says gathered, sent the page
	// a frame's worth at a time - and the times in it put on the page's
	// clock.
	let hears: ((m: PageSays) => void) | undefined;
	const court: End<CourtSays, PageSays> = {
		say: (m) => {
			if (m.k === "sound") {
				m = { k: "sound", score: { ...m.score, at: m.score.at - fromPage } };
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
	const memory = watchMemory();
	let stopFrames: (() => void) | undefined;
	let stopLooks: (() => void) | undefined;
	let stopGame: (() => void) | undefined;
	return (m) => {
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
					case "floor":
						hears?.({ k: "floor", floor: floorHere(said.floor) });
						return;
				}
				hears?.(said);
				return;
			}
			case "draw":
				stopLooks = made.looks.start();
				stopGame = made.game.start();
				stopFrames = made.frames({
					canvas: { current: m.canvas },
					gpuCanvas: { current: m.gpuCanvas },
					place: { current: m.place },
					cardOnly: true,
				});
				return;
			case "svg": {
				const a = asks.get(m.n);
				asks.delete(m.n);
				if (a) {
					if (m.got) {
						a.resolve(m.got as never);
					} else {
						a.reject(new Error(m.failed ?? "not painted"));
					}
				}
				return;
			}
			case "stop":
				stopFrames?.();
				stopGame?.();
				stopLooks?.();
				memory();
				for (const a of asks.values()) {
					a.reject(new Error("the court is gone"));
				}
				asks.clear();
				svgBy(undefined);
				return;
			case "probe":
			case "make":
				return;
		}
	};
};

// The home floor's picture as the page hands it over (an ImageBitmap - see
// courtHost.ts), on a canvas of this thread's own: laid on as it is, pixel
// for pixel.
const floorHere = (floor: FloorSaid | undefined): FloorSaid | undefined => {
	if (!floor) {
		return undefined;
	}
	const pic = floor.pic.canvas as unknown as ImageBitmap;
	if (!("close" in pic)) {
		return floor;
	}
	const canvas = makeCanvas(pic.width, pic.height);
	pen2d(canvas)!.drawImage(pic, 0, 0);
	pic.close();
	return { ...floor, pic: { ...floor.pic, canvas } };
};
