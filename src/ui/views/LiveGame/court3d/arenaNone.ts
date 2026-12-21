import { BOARD_SCREENS, type BoardScreen } from "./arena.ts";
import { makeCanvas, type PicCanvas } from "./canvases.ts";
import type { ArenaPaint, Venue } from "./scene.ts";

// No building: a room of its own instead (see Venue.room), so none of the
// arena's pictures is ever drawn - a pixel for each it must have all the
// same.
let noArena: ArenaPaint | undefined;
export const arenaNone = (): ArenaPaint => {
	if (!noArena) {
		const px = makeCanvas(1, 1);
		const screens = Object.fromEntries(
			BOARD_SCREENS.map((screen) => [screen, px]),
		) as Record<BoardScreen, PicCanvas>;
		noArena = {
			crowd: () => ({ stands: px, standsUp: px, standsWave: px }),
			boards: { wall: screens, ribbon: screens },
			rafters: () => px,
			tableTop: px,
			tableFront: px,
			bench: [px, px],
		};
	}
	return noArena;
};

// A PLACE WITH NOTHING OF THE ARENA IN IT: a room of its own (see
// Venue.room), and no court laid in it (the practice gym's: its floor and
// its baskets are the home court's). The building, its boards, its banners,
// its bowl, its crowd and the home floor's picture are none of them made
// for it.
export const noArenaIn = (venue: Venue | undefined): boolean =>
	!!venue?.room && !venue.court;
