import { makeCanvas } from "./canvases.ts";
import type { CrewMember } from "./crewWho.ts";
import type { ArenaPaint, Venue } from "./scene.ts";

// No building: a room of its own instead (see Venue.room), so none of the
// arena's pictures is ever drawn - a pixel for each it must have all the
// same.
let noArena: ArenaPaint | undefined;
export const arenaNone = (): ArenaPaint => {
	if (!noArena) {
		const px = makeCanvas(1, 1);
		const screens = () => px;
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

// THE COURT ALONE: a game with nothing round it - or no more than one picture of
// it, see gpu/still.ts - on a device its owner has told to take it easy (see
// quality.ts `arena`). Its floor, its baskets, the ten
// men, the officials and the two coaches, in the dark: no stands, no crowd, no
// benches, no table, no board over center court - none of their files fetched,
// nothing of them painted, nobody there worked out. (The looks round the
// building over a break: a gym's, across the floor - see scene.ts arenaAim.)
export const COURT_ALONE: Venue = {
	floor: () => {},
	items: () => [],
	court: true,
};
export const onCourtAlone = (m: CrewMember): boolean =>
	m.role === "ref" || m.role === "coach";

// A PLACE WITH NOTHING OF THE ARENA IN IT: a room of its own (see
// Venue.room), and no court laid in it (the practice gym's: its floor and
// its baskets are the home court's). The building, its boards, its banners,
// its bowl, its crowd and the home floor's picture are none of them made
// for it.
export const noArenaIn = (venue: Venue | undefined): boolean =>
	!!venue?.room && !venue.court;
