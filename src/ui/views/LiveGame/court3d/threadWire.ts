import type { SvgPaint } from "./canvases.ts";
import type { Carried, Carrier } from "./carry.ts";
import type { CardHere } from "./far/cardWire.ts";
import type { CourtBeside, PageBeside } from "./far/besides.ts";
import type { Here } from "./here.ts";
import type { PageFont } from "./pictureFonts.ts";
import type { PartsSaid } from "./threadParts.ts";
import type { Probed } from "./threadProbe.ts";
import type { CourtPicture } from "./courtTexture.ts";
import type { CourtSays, FloorSaid, PageSays } from "./wall.ts";

// WHAT CROSSES BETWEEN THE PAGE AND THE COURT ON A THREAD OF ITS OWN (see
// courtThread.ts, courtHost.ts): the wall's messages (see wall.ts) - the
// court's a frame's worth at a time - and round them what the court there
// can't have but from the page: the device as the page has it, the fonts its
// stylesheets declare (see pictureFonts.ts), this browser's settings and the court's own kept on it (written back as it
// keeps them), the log's lines, a drawing in SVG painted (see canvases.ts
// svgPainted), the home floor's picture, a worker of its own (the heads' -
// see headWorker.ts: made by the page, not by the court there, and joined
// to it by a channel of their own).
//
// A picture crosses as its pixels, read back (see canvases.ts pixelsOn),
// carried as the worker was seen to get them (see carry.ts): never an
// ImageBitmap, never bytes it was not seen to get (in Safari on Alex's
// iPhone, 12-14, neither came: a bare floor, faceless heads).
//
// Times: each thread's own clock (performance.now()) starts when it does,
// so a time said across is put on the other's (`origin`: the page's
// performance.timeOrigin) - a log line's, ms since 1970, needs none.

export type ToThread =
	// Can it draw there (see threadProbe.ts)? Before it, a test of each way
	// pixels can be carried (see carry.ts).
	| { t: "probe"; as: "draws" | "ahead" }
	| { t: "carry"; c: Carried }
	// A court on its way: what of it goes by no game made ready (see
	// courtReady.ts) - `frames` as below, if its card is up there already.
	| {
			t: "coming";
			here: Here;
			store: Record<string, string>;
			frames?: MessagePort;
	  }
	// And the building it will be in, once that is known (see bowlData.ts).
	| { t: "building"; key: string }
	// The court made, before anything else is said it.
	| {
			t: "make";
			here: Here;
			fonts: PageFont[];
			store: Record<string, string>;
			origin: number;
			paused: boolean;
			skips: number;
			// A line of their own (see courtHost.ts `line`): all the page
			// says after this but its canvases comes this way.
			line: MessagePort;
			// And one to whoever shows its frames, worked out ahead of the
			// screen (see far/screenWire.ts) - none, said as it was coming.
			frames?: MessagePort;
	  }
	| { t: "say"; m: PageSays }
	// The game as far as it is staged, a part at a time (see threadParts.ts).
	| PartsSaid
	// The home floor's picture (see wall.ts FloorSaid): its pixels, w x h.
	| {
			t: "floor";
			floor: Omit<FloorSaid, "pic"> & { pic: Omit<CourtPicture, "canvas"> };
			px: Carried;
			w: number;
			h: number;
	  }
	// Its frames on these canvases (today's, the card's - the page's own,
	// handed over), from where the picture is (see resolution.ts).
	| {
			t: "draw";
			canvas: OffscreenCanvas;
			gpuCanvas: OffscreenCanvas;
			place: string;
	  }
	// Or worked out there ahead of the screen, the card elsewhere (see
	// far/farCard.ts): the card as it is there - none, said here by who has
	// it (see courtReady.ts). (`apart`: shown by a thread of its own, not the
	// page.)
	| {
			t: "ahead";
			card: CardHere | undefined;
			place: string;
			apart: boolean;
	  }
	// What is up and held on the page beside it (see far/besides.ts).
	| { t: "beside"; m: PageBeside }
	// The nth drawing asked for, painted - its pixels -, or not.
	| {
			t: "svg";
			n: number;
			got?: Carried;
			failed?: string;
	  }
	// The nth worker asked for would not start, or fell over.
	| { t: "workerBroke"; n: number }
	| { t: "stop" };

// What a message hands over, not copied.
export type Handed = ArrayBuffer | OffscreenCanvas | MessagePort;

export type FromThread =
	| { t: "probed"; probed: Probed }
	// A test of a way pixels can be carried, come (and come right, or not).
	| { t: "carried"; how: Carrier; right: boolean }
	// A frame's worth: what the court said, the log's lines ([ms since
	// 1970, text]), the settings it kept ([key, value - null, taken out]).
	| {
			t: "out";
			says: CourtSays[];
			log: [number, string][];
			store: [string, string | null][];
	  }
	// What it holds there, the step it is drawn at (see far/besides.ts).
	| { t: "beside"; m: CourtBeside }
	| { t: "svg"; n: number; p: SvgPaint }
	// A worker of the app's own (see here.ts workerScript), started by the
	// page and handed `port` - the court's channel to it; and put down.
	| { t: "worker"; n: number; name: string; port: MessagePort }
	| { t: "workerEnd"; n: number }
	// Something went wrong there that it could not get past.
	| { t: "broke"; why: string }
	// Told to stop, and all it can let go of itself let go of: to be put down.
	| { t: "stopped" };
