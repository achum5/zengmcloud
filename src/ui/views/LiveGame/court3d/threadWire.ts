import type { SvgPaint } from "./canvases.ts";
import type { Here } from "./here.ts";
import type { Probed } from "./threadProbe.ts";
import type { CourtSays, PageSays } from "./wall.ts";

// WHAT CROSSES BETWEEN THE PAGE AND THE COURT ON A THREAD OF ITS OWN (see
// courtThread.ts, courtHost.ts): the wall's messages (see wall.ts) - the
// court's a frame's worth at a time - and round them what the court there
// can't have but from the page: the device as the page has it, this
// browser's settings and the court's own kept on it (written back as it
// keeps them), the log's lines, a drawing in SVG painted (see canvases.ts
// svgPainted).
//
// Times: each thread's own clock (performance.now()) starts when it does,
// so a time said across is put on the other's (`origin`: the page's
// performance.timeOrigin) - a log line's, ms since 1970, needs none.

export type ToThread =
	// Can it draw there (see threadProbe.ts)?
	| { t: "probe" }
	// The court made, before anything else is said it.
	| {
			t: "make";
			here: Here;
			store: Record<string, string>;
			origin: number;
			paused: boolean;
			skips: number;
	  }
	| { t: "say"; m: PageSays }
	// Its frames on these canvases (today's, the card's - the page's own,
	// handed over), from where the picture is (see resolution.ts).
	| {
			t: "draw";
			canvas: OffscreenCanvas;
			gpuCanvas: OffscreenCanvas;
			place: string;
	  }
	// The nth drawing asked for, painted (or its pixels), or not.
	| {
			t: "svg";
			n: number;
			got?: ImageBitmap | Uint8ClampedArray;
			failed?: string;
	  }
	| { t: "stop" };

export type FromThread =
	| { t: "probed"; probed: Probed }
	// A frame's worth: what the court said, the log's lines ([ms since
	// 1970, text]), the settings it kept ([key, value - null, taken out]).
	| {
			t: "out";
			says: CourtSays[];
			log: [number, string][];
			store: [string, string | null][];
	  }
	| { t: "svg"; n: number; p: SvgPaint; px: boolean }
	// Something went wrong there that it could not get past.
	| { t: "broke"; why: string };
