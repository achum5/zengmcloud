import { allReadBack, type PicCanvas } from "./canvases.ts";
import { makeScreen, type Screen } from "./far/aheadOfScreen.ts";
import type { CardHere } from "./far/cardWire.ts";
import { type FarCard, handedOf, makeFarCard } from "./far/farCard.ts";
import type { FromScreen, ToScreen } from "./far/screenWire.ts";
import { loadFilm } from "./film/load.ts";
import { filmHere } from "./film/setting.ts";
import { printAhead } from "./gameBall.ts";
import { menAhead, menMadeAhead } from "./gpu/men.ts";
import { cardAhead } from "./gpu/scene.ts";
import { BOARD_FACES, boardFacesIn } from "./boardArt.ts";
import { loadBowl } from "./bowlData.ts";
import { bowlPicturesAhead } from "./bowlGl.ts";
import { qualityHere } from "./quality.ts";
import { loadMesh } from "./meshBody.ts";
import { loadFinishes } from "./moves/finish.ts";

// THE COURT'S THREAD MADE READY FOR A GAME THERE IS NONE OF YET (see
// courtHost.ts A COURT ON ITS WAY): all of it that goes by no game - its code,
// loaded as this is; the players' body, and what is worked out of it (see
// gpu/men.ts menAhead); its card, up already on the thread that is to show its
// frames, and on it the body and every program that draws one, its head and the
// building round them. The court made here after (see courtThread.ts) finds each
// of them done.

// (The body worked out so long at a time, the page heard between.)
const SLICE_MS = 40;
// (And what is to be made on its card looked in on this often, for so long at
// the most: ms.)
const MORE_MS = 50;
const MORE_MOST_MS = 20_000;

// Its card: up yet or not, and what is to be done once it is.
export type CourtCard = { canvas: PicCanvas; card: FarCard };
type Coming = {
	frames: MessagePort;
	screen: Screen;
	// (From whoever shows its frames.)
	hear: (m: FromScreen) => void;
	// The court's from now on, once it is up.
	take: (on: (card: CourtCard) => void) => void;
};
let coming: Coming | undefined;
export const courtCardComing = () => coming;

const cardComing = (frames: MessagePort): Coming => {
	const screen = makeScreen();
	let up: CourtCard | undefined;
	let taken: ((card: CourtCard) => void) | undefined;
	// (All that can be made on it asked for, the rest as what it goes by
	// comes in - so long at most: a file never in is the game's to go without.)
	let timer: ReturnType<typeof setInterval> | undefined;
	const more = () => {
		if (!up || taken) {
			clearInterval(timer);
			return;
		}
		if (cardAhead(up.canvas, true)) {
			clearInterval(timer);
		}
		if (up.card.any()) {
			const f = up.card.take();
			frames.postMessage({ t: "early", f } satisfies ToScreen, handedOf(f));
		}
	};
	const go = () => {
		timer = setInterval(more, MORE_MS);
		setTimeout(() => {
			clearInterval(timer);
		}, MORE_MOST_MS);
	};
	const cardIs = (here: CardHere) => {
		up = makeFarCard(here, () => screen.ready);
		if (taken) {
			taken(up);
		} else {
			go();
		}
	};
	const c: Coming = {
		frames,
		screen,
		hear: (m) => {
			if (m.t === "here") {
				cardIs(m.card);
			} else if (m.t === "card") {
				if (m.m.lost && !taken) {
					// (Of no use to a court: another thread's, then.)
					throw new Error("its card lost");
				}
				up?.card.hear(m.m);
			}
		},
		take: (on) => {
			taken = on;
			if (up) {
				on(up);
			}
		},
	};
	frames.onmessage = (e: MessageEvent<FromScreen>) => {
		c.hear(e.data);
	};
	return c;
};

// (`frames`: the line to whoever shows its frames, its card on the way there -
// none, where that is only up with the page's canvas.) Done once the body is.
export const getCourtReady = (
	frames: MessagePort | undefined,
): Promise<unknown> => {
	// (The film its men go by, if they do, and their finishes at the rim.)
	if (filmHere()) {
		loadFilm().catch(() => undefined);
	}
	loadFinishes().catch(() => undefined);
	// (Its boards' lettering, some 100 KB: as each is first asked for, Safari
	// does nothing else on this thread for a tenth of a second or more.)
	void boardFacesIn(BOARD_FACES);
	const body = loadMesh().then(() =>
		menMadeAhead()
			? true
			: menAhead((work) => {
					setTimeout(() => {
						const till = performance.now() + SLICE_MS;
						work(() => till - performance.now());
					}, 0);
				}),
	);
	body.then(printAhead).catch(() => undefined);
	if (frames) {
		allReadBack();
		coming = cardComing(frames);
	}
	return body;
};
// (Its building, a few MB, and the pictures it is drawn with: asked for as soon
// as it is known which, before the body is worked out - the court asks for the
// same ones, and has them.)
export const buildingReady = (key: string) => {
	void loadBowl(key).then((bowl) => {
		if (bowl && qualityHere().arena === "all") {
			bowlPicturesAhead(bowl);
		}
	});
};
