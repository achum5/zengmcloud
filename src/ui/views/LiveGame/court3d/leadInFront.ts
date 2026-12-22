import { cardUp, type LeadInGraphic } from "./leadIn.ts";

// THE LEAD-IN UP TO THE ARENA, the way a broadcast comes on the air: the city
// the game is in, from the air, and where it is; the matchup over it, then
// the story cards; the broadcast's title, the game ball going by the lens;
// then two doors in the teams' colors shut across the picture - and open on
// the arena, its own lead-in going on from there (leadIn.ts). The same on
// every device. What a device needs done before there is an arena to open on
// goes on behind it: the game built (a phone), the court made ready on its
// card behind the doors. A quick one sees each of them once; a slow one, more
// of the cards over more of the city, till it is there - and either may be
// skipped from the moment there is a game to go to: the doors shut, and open
// on its tip.
//
// This is its running order alone, a clock's (told how long it has been
// since the last frame, and what is there by now): LeadInFront.tsx puts it
// up.

export type FrontTurn =
	// (Its film still on its way.)
	| "black"
	// The city: where it is; the matchup; a story card; nothing over it.
	| "place"
	| "matchup"
	| "card"
	| "clear"
	// The game ball by the lens, and the title.
	| "title"
	// The doors: shutting, shut, opening.
	| "shut"
	| "hold"
	| "open"
	| "gone";

export type Front = {
	turn: FrontTurn;
	// Ms into the turn, and when in it it is over.
	at: number;
	ends: number;
	// Ms since it came on.
	t: number;
	// The city's view that is on (see viewOf): which, ms into it, how long
	// it is to last.
	view: { n: number; at: number; ms: number };
	// Which of the story cards is up, or was last.
	card: number;
	// What has been up: the turns there are one of, how many cards, how many
	// turns waited since those ran out.
	had: Set<FrontTurn>;
	cards: number;
	waited: number;
	// The doors shut (or shutting, or opening).
	doors: boolean;
	// Skipped, and how long since; how long its arena has been there.
	skipped?: number;
	there?: number;
	// None of it but the doors, shut from the first and open as soon as they
	// can be, the story cards over them while they can't: a game come to
	// partway through.
	plain: boolean;
};

// What is there by now.
export type FrontSees = {
	film: "coming" | "here" | "none";
	// How many story cards it has to put up.
	cards: number;
	// The game there to go to - or as good as, by the time the doors are
	// shut.
	ready: boolean;
	// The arena up behind the doors.
	there: boolean;
};

// (ms)
const PLACE_MS = 4600;
const MATCHUP_MS = 6500;
const CARD_MS = 8500;
const CLEAR_MS = 5000;
// (Nothing left to wait for: a turn over once it has been up long enough to
// read.)
const READ_MS: Partial<Record<FrontTurn, number>> = {
	card: 5200,
	clear: 1500,
};
export const TITLE_MS = 2100;
// The doors: across, and all that comes in with them landed.
export const SHUT_ACROSS = 420;
export const SHUT_MS = 1350;
export const OPEN_MS = 650;
// (Up at least so long, shut; and the arena up behind them so long before
// they open - it comes up out of black.)
const HOLD_LEAST = 1500;
const THERE_LEAST = 300;
// Black no longer than this for the film: the title first, over the dark
// set, and the film after it if it has come by then.
const BLACK_MOST = 2200;
// The ball all over the picture, as it goes by the lens: the city's view
// changed under it.
export const BALL_OVER = 330;
// (A graphic up so long after its turn begins, and down so long before its
// end.)
const UP_AFTER = 600;
const DOWN_BEFORE = 450;

const LENGTH: Partial<Record<FrontTurn, number>> = {
	black: BLACK_MOST,
	place: PLACE_MS,
	matchup: MATCHUP_MS,
	card: CARD_MS,
	clear: CLEAR_MS,
	title: TITLE_MS,
	shut: SHUT_MS,
	open: OPEN_MS,
};

const OVER_CITY = new Set<FrontTurn>(["place", "matchup", "card", "clear"]);

export const frontOf = (plain = false): Front => ({
	turn: plain ? "hold" : "black",
	at: 0,
	ends: plain ? Infinity : BLACK_MOST,
	t: 0,
	view: { n: -1, at: 0, ms: 1 },
	card: 0,
	had: new Set(),
	cards: 0,
	waited: 0,
	doors: plain,
	plain,
});

const go = (f: Front, turn: FrontTurn) => {
	f.turn = turn;
	f.at = 0;
	f.ends = LENGTH[turn] ?? Infinity;
	f.had.add(turn);
	if (turn === "shut") {
		f.doors = true;
	} else if (OVER_CITY.has(turn) && !f.doors) {
		f.view = { n: f.view.n + 1, at: 0, ms: f.ends };
	}
};

const nextCard = (f: Front, k: number) => {
	f.card = k;
	go(f, "card");
};

// What comes after the turn that is over.
const next = (f: Front, sees: FrontSees) => {
	if (f.doors) {
		// (No city to put them over: over the doors.)
		if (!sees.ready && f.cards < sees.cards) {
			f.cards += 1;
			nextCard(f, f.cards - 1);
		} else {
			go(f, "hold");
		}
		return;
	}
	if (sees.film === "here") {
		if (!f.had.has("place")) {
			go(f, "place");
			return;
		}
		if (!f.had.has("matchup")) {
			go(f, "matchup");
			return;
		}
		if (f.cards < sees.cards && (f.cards === 0 || !sees.ready)) {
			f.cards += 1;
			nextCard(f, f.cards - 1);
			return;
		}
		if (!sees.ready) {
			// Every card up already: round again, the city on its own first.
			const round = sees.cards + 2;
			const k = f.waited % round;
			f.waited += 1;
			if (k === 0) {
				go(f, "clear");
			} else if (k === 1) {
				go(f, "matchup");
			} else {
				nextCard(f, k - 2);
			}
			return;
		}
	}
	go(f, f.had.has("title") ? "shut" : "title");
};

export const skipFront = (f: Front) => {
	f.skipped ??= 0;
};

// On by `ms`.
export const frontOn = (f: Front, ms: number, sees: FrontSees) => {
	f.at += ms;
	f.t += ms;
	f.view.at += ms;
	if (f.skipped !== undefined) {
		f.skipped += ms;
	}
	f.there = sees.there ? (f.there ?? 0) + ms : undefined;
	if (
		f.skipped !== undefined &&
		f.turn !== "shut" &&
		f.turn !== "hold" &&
		f.turn !== "open" &&
		f.turn !== "gone"
	) {
		go(f, f.doors ? "hold" : "shut");
		return;
	}
	switch (f.turn) {
		case "black":
			if (sees.film !== "coming" || f.at >= f.ends) {
				next(f, sees);
			}
			return;
		case "title":
			if (f.at >= BALL_OVER && f.at - ms < BALL_OVER) {
				f.view = { n: f.view.n + 1, at: 0, ms: PLACE_MS };
			}
			break;
		case "hold": {
			const least = f.plain || f.skipped !== undefined ? 0 : HOLD_LEAST;
			if (
				f.at >= least &&
				(f.there ?? -1) >= THERE_LEAST &&
				(f.skipped ?? Infinity) >= THERE_LEAST
			) {
				go(f, "open");
			} else if (
				f.skipped === undefined &&
				!sees.ready &&
				sees.cards > 0 &&
				f.at >= CLEAR_MS
			) {
				// (Still a way to go: the next there is - every card up already,
				// round again.)
				nextCard(f, f.cards < sees.cards ? f.cards++ : f.waited++ % sees.cards);
			}
			return;
		}
		case "open":
			if (f.at >= f.ends) {
				go(f, "gone");
			}
			return;
		case "gone":
			return;
		default:
			break;
	}
	// (Its film gone from under it.)
	if (OVER_CITY.has(f.turn) && !f.doors && sees.film !== "here") {
		next(f, sees);
		return;
	}
	// (One come to partway through goes straight on, whatever is up.)
	const read = f.plain ? 0 : READ_MS[f.turn];
	if (read !== undefined && sees.ready) {
		f.ends = Math.min(f.ends, Math.max(f.at, read) + DOWN_BEFORE);
	}
	if (f.at >= f.ends) {
		next(f, sees);
	}
};

// THE CITY'S VIEWS (how many shots its film has): each once the way it was
// laid out, then - the game still being built - back the way it came, slower,
// and so on: which shot, and how far along it (0 to 1).
export const viewOf = (
	f: Front,
	shots: number,
): { shot: number; u: number } => {
	const { n, at, ms } = f.view;
	const k = Math.max(0, n);
	const u = Math.min(1, Math.max(0, at / ms));
	return {
		shot: k % shots,
		u: Math.floor(k / shots) % 2 === 0 ? u : 1 - u,
	};
};

// Whether where it is is up, over the city.
export const placeUp = (f: Front) =>
	f.turn === "place" && f.at >= UP_AFTER - 100 && f.at < f.ends - DOWN_BEFORE;

// Which graphic is up (see LeadIn.tsx).
export const frontGraphic = (f: Front): LeadInGraphic | undefined =>
	(f.turn === "matchup" || f.turn === "card") &&
	f.at >= UP_AFTER &&
	f.at < f.ends - DOWN_BEFORE
		? f.turn === "card"
			? cardUp(f.card)
			: "matchup"
		: undefined;

// WHAT THE COURT BEHIND IT IS TO DO (see wall.ts Controls `cover`): nothing
// that would hold the page's thread up while something moves on it; get
// ready, under doors that are shut; on with it, from the moment they open.
export type FrontCover = "moving" | "still";
export const coverOf = (f: Front): FrontCover | undefined =>
	f.turn === "open" || f.turn === "gone"
		? undefined
		: f.doors && f.turn !== "shut"
			? "still"
			: "moving";
