// KEPT ONLY ROUND NOW. What is worked out once a run, once a footfall or once
// a step, and kept for the frames after, is wanted again only round the moment
// being shown - the game is watched one way, on through it. Kept, all of it,
// every run of every man by the fourth quarter is hundreds of megabytes - a
// phone slowed to a crawl, and the picture made coarser to keep up (see
// resolution.ts). So each man's keeps only the last so many put in: the oldest
// goes as a new one comes. (Wanted again - played back, say - it is just
// worked out again, the same.)
//
// Now is TWO PLACES while a play is on: this one, and where the next begins,
// worked out a piece between each two frames (see scene.ts's cutAhead). Room
// for one of them only, and each has the other's out - both worked out over
// again every frame, till the cut. So what every frame asks for of a few
// seconds round it has room for a play and the next: PLAYS_KEPT times what one
// of them takes.
//
// AND THE NEXT PLAY'S STAYS TILL IT IS SHOWN. Only the last so many put in,
// what was made ready for it had to be made in the last second and a half
// before the cut: any sooner, the play shown had it out again by then. All of
// that work in so little time was more than a phone had over, and the pictures
// it had in hand ran out at every cut (Alex's iPhone, 12-26). So what is put in
// for the next play is held (`forNext`): the oldest of the rest goes instead,
// and it can be made ready from the start of the play before. Never more than
// half of the room, the play shown the other half - and held no longer once
// the one after it is begun on (`nextBegun`).
export const PLAYS_KEPT = 2;

// (A play made ready: held till the one after it is begun on. Each court its
// own, where one thread has several.)
export type Next = { held: boolean };
let making: Next | undefined;
// (None begun on here - a game staged: nothing held.)
let any = false;
const holds = new WeakMap<object, { next: Next; keys: Set<unknown> }>();

// The next play begun on: what was held for the one before it (`was`) goes as
// the rest does from here on.
export const nextBegun = (was?: Next): Next => {
	if (was) {
		was.held = false;
	}
	any = true;
	return { held: true };
};
// A piece of it worked out: whatever it puts by held till it is shown.
export const forNext = <T>(next: Next, piece: () => T): T => {
	const was = making;
	making = next;
	try {
		return piece();
	} finally {
		making = was;
	}
};

const hold = (
	next: Next,
	m: Map<unknown, unknown>,
	k: unknown,
	most: number,
) => {
	let held = holds.get(m);
	if (held?.next !== next) {
		held = { next, keys: new Set() };
		holds.set(m, held);
	}
	if (held.keys.size < most >> 1) {
		held.keys.add(k);
	}
};
export const keepIn = <K, V>(m: Map<K, V>, k: K, v: V, most: number): void => {
	m.set(k, v);
	if (making) {
		hold(making, m, k, most);
	}
	if (m.size <= most) {
		return;
	}
	const held = any ? holds.get(m) : undefined;
	if (!held?.next.held) {
		m.delete(m.keys().next().value!);
		return;
	}
	for (const old of m.keys()) {
		if (!held.keys.has(old)) {
			m.delete(old);
			return;
		}
	}
};
