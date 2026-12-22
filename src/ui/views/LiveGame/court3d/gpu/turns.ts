// SEVERAL GAMES ON ONE CARD, EACH IN ITS TURN.
//
// What a game needs on the card is nearly all the same for every game: the
// men's mesh and the programs that draw him, the hair, the net, the table and
// its seats, what the lines are drawn with. A card of its own for each game
// had all of that over again - a second game beside the first on a phone was
// 108 MB more, some 60 of it things the first had already, and 195 MB on a
// computer (measured 2026-12-22). So the games up on a page share one card
// (see scene.ts worksOnto), drawn on it one after another; what is the same for all of
// them is on it once, and what is a game's own - the men on its floor, its
// boards, its building's colors - is told apart by whose turn it is.
//
// So nothing that draws has to be told of the others: it asks for its things
// by the card, as it did, and what is kept for it is its own.

type Gl = WebGL2RenderingContext;

// WHOSE TURN IT IS: the game being drawn, or got ready to be, and the card it
// is on (see scene.ts prepGpu) - the last one to have had it, between.
let turnGl: Gl | undefined;
let turnGame: object | undefined;
export const turnOn = (gl: Gl, game: object) => {
	turnGl = gl;
	turnGame = game;
};
// (Nobody's: the card itself, for what is drawn on it by no game.)
export const whoseTurn = (gl: Gl): object =>
	turnGl === gl && turnGame ? turnGame : gl;

// A GAME'S OWN, kept for the one whose turn it is.
export class PerGame<T> {
	#kept = new WeakMap<object, T>();
	get(gl: Gl): T | undefined {
		return this.#kept.get(whoseTurn(gl));
	}
	set(gl: Gl, it: T): T {
		this.#kept.set(whoseTurn(gl), it);
		return it;
	}
}

// SOMETHING ON THE CARD, AND THE GAMES THAT USE IT: let go of (`drop`) when
// the last of them leaves - so a game gone while others play on leaves
// nothing of its own behind, and takes nothing of theirs. (The last game of
// all: everything on the card let go of at once - see scene.ts dropGpu.)
export type OnCard = {
	gone: boolean;
	games: Set<object>;
	// (The last to use it: that one again, nothing to note.)
	by: object | undefined;
	drop: () => void;
};
const usedBy = new WeakMap<object, Set<OnCard>>();
// Used by the game whose turn it is.
export const using = (gl: Gl, on: OnCard) => {
	const game = whoseTurn(gl);
	if (on.by === game) {
		return;
	}
	on.by = game;
	if (on.games.has(game)) {
		return;
	}
	on.games.add(game);
	const its = usedBy.get(game);
	if (its) {
		its.add(on);
	} else {
		usedBy.set(game, new Set([on]));
	}
};
// Put on the card by the game whose turn it is. (`drop` is kept as long as
// it is: nothing of the page's to be held by it.)
export const putOn = (gl: Gl, drop: () => void): OnCard => {
	const on: OnCard = { gone: false, games: new Set(), by: undefined, drop };
	using(gl, on);
	return on;
};
// Used no more by the game whose turn it is: off the card, if by no other.
export const doneWith = (gl: Gl, on: OnCard) => {
	const game = whoseTurn(gl);
	usedBy.get(game)?.delete(on);
	noLonger(on, game);
};
const noLonger = (on: OnCard, game: object) => {
	on.games.delete(game);
	if (on.by === game) {
		on.by = undefined;
	}
	if (on.games.size === 0 && !on.gone) {
		on.gone = true;
		on.drop();
	}
};
// Off the card now, whoever uses it.
export const takeOff = (on: OnCard) => {
	if (on.gone) {
		return;
	}
	on.gone = true;
	for (const game of on.games) {
		usedBy.get(game)?.delete(on);
	}
	on.games.clear();
	on.by = undefined;
	on.drop();
};

// THINGS ON THE CARD BY WHAT THEY ARE MADE FROM (a picture of the page's, a
// man's lettering), one of each however many games show it. Kept no longer
// than what they are made from is.
export class ByMaker<K extends WeakKey, T> {
	#at = new WeakMap<K, { it: T; on: OnCard }>();
	get(gl: Gl, key: K): T | undefined {
		const kept = this.#at.get(key);
		if (!kept || kept.on.gone) {
			return undefined;
		}
		using(gl, kept.on);
		return kept.it;
	}
	// (Looked at, not used by the game whose turn it is.)
	look(key: K): T | undefined {
		const kept = this.#at.get(key);
		return kept && !kept.on.gone ? kept.it : undefined;
	}
	has(key: K): boolean {
		return this.look(key) !== undefined;
	}
	put(gl: Gl, key: K, it: T, drop: () => void): T {
		this.#at.set(key, { it, on: putOn(gl, drop) });
		return it;
	}
	// Done with by the game whose turn it is.
	done(gl: Gl, key: K) {
		const kept = this.#at.get(key);
		if (kept) {
			doneWith(gl, kept.on);
		}
	}
	// Let go of now.
	drop(key: K) {
		const kept = this.#at.get(key);
		if (kept) {
			this.#at.delete(key);
			takeOff(kept.on);
		}
	}
}

// A GAME GONE: what only it used off the card with it.
export const leaveCard = (game: object) => {
	if (turnGame === game) {
		turnGl = undefined;
		turnGame = undefined;
	}
	const its = usedBy.get(game);
	usedBy.delete(game);
	for (const on of its ?? []) {
		noLonger(on, game);
	}
};
