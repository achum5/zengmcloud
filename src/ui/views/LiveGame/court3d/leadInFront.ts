import { cardUp, type LeadInGraphic } from "./leadInTimes.ts";

// THE LEAD-IN UP TO THE ARENA, the way a broadcast comes on the air: the city
// the game is in, from the air - one short look, nothing over it; the
// broadcast's title, the game ball going by the lens; then two doors in the
// teams' colors shut across the picture - and open on the arena, its own
// lead-in going on from there (leadIn.ts). The same on every device. What a
// device needs done before there is an arena to open on goes on behind it:
// the game built (a phone), the court made ready on its card behind the
// doors. A slow one has the story cards over its doors till it is there,
// never more of the city - and any may be skipped from the moment there is a
// game to go to: the doors shut, and open on its tip.
//
// A broadcast with an opening of its own (see LeadInOpen) has that in place
// of ours: its title for the ball's, and for the doors its own picture of the
// two teams - for as long as each of those takes, all the rest the same.
//
// This is its running order alone, a clock's (told how long it has been
// since the last frame, and what is there by now): LeadInFront.tsx puts it
// up.

export type FrontTurn =
	// (Its film still on its way.)
	| "black"
	// The city.
	| "city"
	// The game ball by the lens, and the title.
	| "title"
	// The doors: shutting, shut - a story card over them - opening.
	| "shut"
	| "hold"
	| "card"
	| "open"
	| "gone";

export type Front = {
	turn: FrontTurn;
	// Ms into the turn, and when in it it is over.
	at: number;
	ends: number;
	// Ms since it came on.
	t: number;
	// The city in the picture; and how long since it came up.
	city: boolean;
	cityFor: number;
	// Which of the story cards is up, or was last; how many have been; how
	// many more turns of them since those ran out.
	card: number;
	cards: number;
	waited: number;
	// The turns there are one of, had already.
	had: Set<FrontTurn>;
	// The doors shut (or shutting, or opening).
	doors: boolean;
	// Skipped, and how long since; how long its arena has been there.
	skipped?: number;
	there?: number;
	// How long its own title and doors take, for a broadcast's own (see
	// FrontOwn).
	own?: FrontOwn;
	// None of it but the doors, shut from the first and open as soon as they
	// can be, the story cards over them while they can't: a game come to
	// partway through. (`shuts`: across the picture there is, first.)
	plain: boolean;
	shuts?: true;
};

// A broadcast's own opening, how long each part of it takes (ms): its title
// (0: it has none); its picture of the two teams to be all in; and to go.
// (`hold`: that picture up at least so long, once in, where not for as long
// as the doors.)
export type FrontOwn = {
	title: number;
	shut: number;
	open: number;
	hold?: number;
};

// What is there by now.
export type FrontSees = {
	// (Its own opening's pictures and lettering still on their way.)
	art?: "coming" | "here";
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
const CITY_MS = 3400;
// (How long its film's first shot goes on for: it is cut away from on the
// move.)
const SHOT_MS = 4600;
const CARD_MS = 8500;
// (Nothing left to wait for: a card over once it has been up long enough to
// read.)
const READ_MS = 5200;
// (The doors on their own between two cards.)
const BETWEEN_MS = 5000;
// (As good as there, by its own word, and still not up: the cards go on.)
const STUCK_MS = 9000;
export const TITLE_MS = 2100;
// The doors: across, and all that comes in with them landed.
export const SHUT_ACROSS = 420;
export const SHUT_MS = 1350;
// (Nothing to be seen between them any more, to the last frame of it.)
const ACROSS_MS = SHUT_ACROSS + 40;
// (All of that as good as still: what is made ready behind them can hold the
// page up from here on.)
const LANDED_MS = 1100;
export const OPEN_MS = 650;
// (Up at least so long, shut; and the arena up behind them so long before
// they open - it comes up out of black.)
const HOLD_LEAST = 1500;
const THERE_LEAST = 300;
// Black no longer than this for the film: the title first, over the dark
// set, and the film after it if it has come by then.
const BLACK_MOST = 2200;
// The ball all over the picture, as it goes by the lens: the city cut away
// from under it, to the title's own dark set.
export const BALL_OVER = 330;
// (A graphic up so long after its turn begins, and down so long before its
// end.)
const UP_AFTER = 600;
const DOWN_BEFORE = 450;

const LENGTH: Partial<Record<FrontTurn, number>> = {
	black: BLACK_MOST,
	city: CITY_MS,
	card: CARD_MS,
	title: TITLE_MS,
	shut: SHUT_MS,
	open: OPEN_MS,
};

export const frontOf = (
	plain = false,
	own?: FrontOwn,
	shuts = false,
): Front => ({
	turn: shuts ? "shut" : plain ? "hold" : "black",
	at: 0,
	ends: shuts ? (own?.shut ?? SHUT_MS) : plain ? Infinity : BLACK_MOST,
	t: 0,
	city: false,
	cityFor: 0,
	card: 0,
	cards: 0,
	waited: 0,
	had: new Set(own?.title === 0 ? ["title"] : []),
	doors: plain,
	plain,
	...(shuts ? { shuts } : {}),
	...(own ? { own } : {}),
});

const go = (f: Front, turn: FrontTurn) => {
	f.turn = turn;
	f.at = 0;
	f.ends =
		(turn === "title" || turn === "shut" || turn === "open"
			? f.own?.[turn]
			: undefined) ??
		LENGTH[turn] ??
		Infinity;
	f.had.add(turn);
	f.doors ||= turn === "shut";
	// (Ours come over the city as it goes on under them; a broadcast's own is
	// cut to.)
	if (f.own || (turn !== "shut" && turn !== "title")) {
		f.city = turn === "city";
	}
};

const nextCard = (f: Front, k: number) => {
	f.card = k;
	go(f, "card");
};

// What comes after the turn that is over.
const next = (f: Front, sees: FrontSees) => {
	if (f.doors) {
		// (Still a way to go: the cards over them - a broadcast's own picture
		// seen first.)
		if (!sees.ready && f.cards < sees.cards && !(f.own && f.turn === "shut")) {
			nextCard(f, f.cards++);
		} else {
			go(f, "hold");
		}
	} else if (sees.film === "here" && !f.had.has("city")) {
		go(f, "city");
	} else {
		go(f, f.had.has("title") ? "shut" : "title");
	}
};

export const skipFront = (f: Front) => {
	f.skipped ??= 0;
};

// On by `ms`.
export const frontOn = (f: Front, ms: number, sees: FrontSees) => {
	f.at += ms;
	f.t += ms;
	f.cityFor += f.city ? ms : 0;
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
			if ((sees.film !== "coming" && sees.art !== "coming") || f.at >= f.ends) {
				next(f, sees);
			}
			return;
		case "title":
			f.city &&= f.at < BALL_OVER;
			break;
		case "shut":
			f.city &&= f.at <= SHUT_ACROSS;
			break;
		case "city":
			// (Its film gone from under it.)
			if (sees.film !== "here") {
				f.ends = f.at;
			}
			break;
		case "card":
			// (One come to partway through goes straight on, whatever is up.)
			if (sees.ready) {
				f.ends = Math.min(
					f.ends,
					Math.max(f.at, f.plain ? 0 : READ_MS) + DOWN_BEFORE,
				);
			}
			break;
		case "hold": {
			const least =
				f.plain || f.skipped !== undefined ? 0 : (f.own?.hold ?? HOLD_LEAST);
			if (
				f.at >= least &&
				(f.there ?? -1) >= THERE_LEAST &&
				(f.skipped ?? Infinity) >= THERE_LEAST
			) {
				go(f, "open");
			} else if (
				f.skipped === undefined &&
				sees.cards > 0 &&
				f.at >= (sees.ready ? STUCK_MS : BETWEEN_MS)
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
	if (f.at >= f.ends) {
		next(f, sees);
	}
};

// Whether its doors, shutting across the picture there is, are shut and all that
// came in with them still: what lets go of that picture can hold the page up.
export const frontShut = (f: Front): boolean =>
	f.turn !== "shut" || f.at >= (f.own?.shut ?? LANDED_MS);

// Whether the picture under it is still to be seen: its doors not across yet.
export const frontClear = (f: Front): boolean =>
	f.turn === "open" ||
	f.turn === "gone" ||
	(f.shuts === true && f.turn === "shut" && f.at < (f.own?.shut ?? ACROSS_MS));

// How far along its shot the city is (0 to 1).
export const cityAt = (f: Front) => Math.min(1, f.cityFor / SHOT_MS);

// Which graphic is up (see LeadIn.tsx).
export const frontGraphic = (f: Front): LeadInGraphic | undefined =>
	f.turn === "card" && f.at >= UP_AFTER && f.at < f.ends - DOWN_BEFORE
		? cardUp(f.card)
		: undefined;

// WHAT THE COURT BEHIND IT IS TO DO (see wall.ts Controls `cover`): nothing
// that would hold the page's thread up while something moves on it; get
// ready, under doors that are shut; on with it, from the moment they open.
//
// Shutting: still moving, but nothing between now and there being a court to
// see - time it is got ready on threads of its own, where it has them (see
// Court3D.tsx).
export type FrontCover = "moving" | "shutting" | "still";
export const coverOf = (f: Front): FrontCover | undefined =>
	f.turn === "open" || f.turn === "gone"
		? undefined
		: f.doors && (f.turn !== "shut" || (!f.own && f.at >= LANDED_MS))
			? "still"
			: f.turn === "shut"
				? "shutting"
				: "moving";
