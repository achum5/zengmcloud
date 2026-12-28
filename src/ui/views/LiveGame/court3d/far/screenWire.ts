import type { Probed } from "../threadProbe.ts";
import type { CourtSays } from "../wall.ts";
import type { CardFrame, CardHere, CardSays, ScreenSays } from "./cardWire.ts";
import type { TurnCame } from "./screenTurns.ts";

// WHAT CROSSES BETWEEN THE COURT'S THREAD AND WHOEVER SHOWS ITS FRAMES (see
// onScreen.ts), on a line of their own: the page is not between them, whatever
// it is at.
export type ToScreen =
	// A frame worked out ahead: what the card is to be told when it is to be
	// seen, and what the court says with it, heard then.
	| { t: "frame"; f: CardFrame; says: CourtSays[] }
	// Said between frames: heard after what those in hand say.
	| { t: "says"; says: CourtSays[] };
export type FromScreen =
	// What the screen has to say of each frame, and what the card has.
	{ t: "screen"; m: ScreenSays } | { t: "card"; m: CardSays };

// AND BETWEEN THE PAGE AND A THREAD THAT SHOWS THEM (see screenThread.ts). The
// worker's own way, or on `line` (see courtHost.ts).
export type ToShows =
	| { t: "probe" }
	| {
			t: "show";
			canvas: OffscreenCanvas;
			frames: MessagePort;
			line: MessagePort;
			forced: boolean;
			swaps: boolean;
			// (Its log wanted, what it stops for to tell it as well.)
			looked: boolean;
			// (The page's performance.timeOrigin.)
			origin: number;
	  }
	// A turn of the screen's has come - the worker's own way, that goes straight
	// to it: what is on a line Safari has the worker fetch from the page's
	// thread, once that is done with its own part of the turn.
	| { t: "turn"; m: TurnCame }
	// (On the line.)
	| { t: "stop" };
export type FromShows =
	| { t: "probed"; probed: Probed }
	| { t: "here"; card: CardHere }
	| { t: "says"; says: CourtSays[] }
	// (When, ms since 1970: see runLog.ts logTo.)
	| { t: "log"; at: number; text: string }
	| { t: "broke"; why: string }
	// (Told to stop, the card let go of: to be put down. The worker's own way.)
	| { t: "stopped" };
