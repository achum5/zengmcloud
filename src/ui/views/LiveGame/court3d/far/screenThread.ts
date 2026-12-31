import { logTo } from "../runLog.ts";
import { probeHere } from "../threadProbe.ts";
import type { CourtSays } from "../wall.ts";
import { type OnScreen, showFrames } from "./onScreen.ts";
import { heardTurns } from "./screenTurns.ts";
import type { FromShows, Opens, ToShows } from "./screenWire.ts";

// THE FRAMES WORKED OUT AHEAD, SHOWN BY A THREAD THAT DOES NOTHING ELSE (see
// onScreen.ts, and screenHost.ts for the page's side of it). They were shown by
// the page, which was at something else about once a second as a frame's turn
// came - the play-by-play drawn again, its memory cleared -, and that frame
// missed the screen by a few ms, with a dozen more in hand behind it. Here
// there is nothing for a turn to wait for: the canvas is this thread's, the
// frames come straight from the court's, its memory is next to nothing to
// clear, and a turn the page is late with is begun without it (see
// screenTurns.ts).
export const serveScreen = () => {
	let say = (m: FromShows) => {
		self.postMessage(m);
	};
	let onScreen: OnScreen | undefined;
	let turns: ReturnType<typeof heardTurns> | undefined;
	const broke = (why: string) => {
		say({ t: "broke", why });
	};
	self.addEventListener("error", (e) => {
		broke(String(e.message ?? e));
	});
	self.addEventListener("unhandledrejection", (e) => {
		broke(String(e.reason));
	});
	// ITS CARD, up before there is a canvas to show on (`canvas`: none yet) or
	// with it.
	let port: MessagePort | undefined;
	const open = (
		{ frames, forced, swaps, looked, origin }: Opens,
		canvas: OffscreenCanvas | undefined,
	) => {
		port = frames;
		// (The page's clock on this one's.)
		const toPage = performance.timeOrigin - origin;
		const clock = () => performance.now() + toPage;
		turns = heardTurns(clock);
		// (What the court said with a frame: the page told in one go.)
		let says: CourtSays[] = [];
		onScreen = showFrames(canvas, frames, {
			forced,
			swaps,
			looked,
			turns,
			clock,
			where: "its thread",
			hear: (m) => {
				if (says.length === 0) {
					queueMicrotask(() => {
						const all = says;
						says = [];
						say({ t: "says", says: all });
					});
				}
				says.push(m);
			},
			broke,
		});
	};
	const show = ({ canvas, line, as }: Extract<ToShows, { t: "show" }>) => {
		say = (m) => {
			line.postMessage(m);
		};
		logTo((at, text) => {
			say({ t: "log", at, text });
		});
		line.onmessage = (e: MessageEvent<ToShows>) => {
			if (e.data.t === "stop") {
				onScreen?.stop();
				onScreen = undefined;
				port?.close();
				line.close();
				self.postMessage({ t: "stopped" } satisfies FromShows);
			}
		};
		if (as) {
			open(as, canvas);
		} else if (onScreen && !onScreen.onto(canvas)) {
			onScreen.stop();
			onScreen = undefined;
		}
		if (onScreen) {
			say({ t: "here", card: onScreen.here });
		} else {
			broke("no card");
		}
	};
	self.onmessage = (e: MessageEvent<ToShows>) => {
		const m = e.data;
		if (m.t === "turn") {
			turns?.hear(m.m);
		} else if (m.t === "probe") {
			say({ t: "probed", probed: probeHere("shows") });
		} else if (m.t === "coming") {
			open(m.as, undefined);
			if (!onScreen) {
				broke("no card");
			}
		} else if (m.t === "show") {
			show(m);
		}
	};
};
