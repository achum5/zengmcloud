// WORK DONE A LITTLE AT A TIME BETWEEN THE GAME'S FRAMES - faces drawn one
// at a time (see faces.ts inTurn), long painting in slices (see slices.ts),
// the men made ahead under the open (see Court3D's menIdle): a turn just
// after a frame of the screen's, then the next after the next.
//
// A screen's frames come 60 a second on a phone, but 120, 144 or 240 on
// many a desktop's - while the game is drawn at most 60 times a second
// (see pace.ts). A turn after every one of the screen's frames was then
// four turns to each of the game's on a screen of 240: four faces drawn,
// four slices painted, between two of its frames - more than the time
// between them - and the game's frames came late behind them, held up by
// work meant to fit in between. So a turn comes just after a frame of the
// game's, as on a phone - or, when no game is being drawn or it skipped
// one, no sooner than a frame of 60 after the last.
import { FRAME_GAP_MS } from "./pace.ts";

// When the game last drew a frame (its frame's time - see broadcast.ts
// runFrames).
let drawnAt = -Infinity;
export const frameDrawn = (now: number) => {
	drawnAt = now;
};

// Each kind of work its own turns (each as many as before, on a screen of
// 60): `ask(go)` runs `go` in a turn of its own.
export const betweenFrames = (): ((go: () => void) => void) => {
	let last = -Infinity;
	const ask = (go: () => void) => {
		if (typeof requestAnimationFrame !== "function") {
			setTimeout(go, 0);
			return;
		}
		requestAnimationFrame((now) => {
			// (Once all of this frame's are through: the game's own, whose
			// frame it may be, with them.)
			setTimeout(() => {
				const mine =
					now - last >= FRAME_GAP_MS &&
					(drawnAt === now || now - drawnAt >= FRAME_GAP_MS);
				if (!mine) {
					ask(go);
					return;
				}
				last = now;
				go();
			}, 0);
		});
	};
	return ask;
};
