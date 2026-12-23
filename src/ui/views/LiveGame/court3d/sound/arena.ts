import { hash01 } from "./mix.ts";

// NO TWO ARENAS SOUND THE SAME: each has its own horn, its own crate of
// records and the pitch its sound system runs them at, how much its crew puts
// on under play, an organist or none, a crowd louder or quieter than the
// next, and a roof that rings longer or shorter. All of it off the building's
// name - the same building the same every night, on every device - within what
// thirty of them are apart. Nothing more held or played for it: the same
// recordings, a different share of them.
export type ArenaSound = {
	// The horn's pitch against its recording's; its sound system's.
	horn: number;
	pitch: number;
	// How often a beat goes in under a possession, the defense's one, into a
	// dead ball, and after a big one: against an average building's.
	offense: number;
	defense: number;
	dead: number;
	sting: number;
	// One in so many of its dead balls the organist's (0: hasn't got one).
	organ: number;
	// Its crowd, louder or quieter (dB).
	loud: number;
	// How long it rings (against its size's: see bank.ts echoOf).
	ring: number;
	// Which of a sound's `n` files are its own: so many of them, the same ones
	// always.
	own: (slot: string, n: number) => number[] | undefined;
};

// (An unnamed building: an average one, with everything.)
const ANY: ArenaSound = {
	horn: 1,
	pitch: 1,
	offense: 1,
	defense: 1,
	dead: 1,
	sting: 1,
	organ: 3,
	loud: 0,
	ring: 1,
	own: () => undefined,
};

// (Horns run from about two tones under ours to a tone over it.)
const HORN: readonly [number, number] = [0.8, 1.12];
const PITCH: readonly [number, number] = [0.95, 1.05];
const OFFENSE: readonly [number, number] = [0.8, 1.05];
const DEFENSE: readonly [number, number] = [0.8, 1.05];
const DEAD: readonly [number, number] = [0.4, 1.7];
const STING: readonly [number, number] = [0.6, 1.3];
// So many buildings have an organist: his, one dead ball in two; the rest
// never.
const ORGANISTS = 0.3;
const ORGANIST_EVERY = 2;
const LOUD: readonly [number, number] = [-1.5, 1.5];
const RING: readonly [number, number] = [0.8, 1];
// Of each kind of record, a building has so many of them (its share, never
// under the least nor over the most: what a device fetches in a game).
const OWN_SHARE = 0.65;
const OWN_LEAST = 3;
const OWN_MOST = 5;
const OWN_KINDS = new Set([
	"musicBreak",
	"musicDead",
	"musicOffense",
	"musicDefense",
	"musicSting",
]);

const seedOf = (name: string): number => {
	let h = 0x811c9dc5;
	for (const ch of name.trim().toLowerCase()) {
		h = Math.imul(h ^ ch.codePointAt(0)!, 0x01000193);
	}
	return (h >>> 0) % 1_000_003;
};

const known = new Map<string, ArenaSound>();
export const arenaSoundOf = (name: string | undefined): ArenaSound => {
	if (!name) {
		return ANY;
	}
	let a = known.get(name);
	if (!a) {
		const seed = seedOf(name);
		const at = (k: number, [lo, hi]: readonly [number, number]) =>
			lo + (hi - lo) * hash01(seed, 100 + k);
		a = {
			horn: at(1, HORN),
			pitch: at(2, PITCH),
			offense: at(3, OFFENSE),
			defense: at(4, DEFENSE),
			dead: at(5, DEAD),
			sting: at(6, STING),
			organ: hash01(seed, 107) < ORGANISTS ? ORGANIST_EVERY : 0,
			loud: at(8, LOUD),
			ring: at(9, RING),
			own: (slot, n) => {
				const m = Math.min(
					OWN_MOST,
					Math.max(OWN_LEAST, Math.round(n * OWN_SHARE)),
				);
				if (!OWN_KINDS.has(slot) || m >= n) {
					return undefined;
				}
				return Array.from({ length: n }, (_, k) => k)
					.sort((p, q) => hash01(seed + p, 120) - hash01(seed + q, 120))
					.slice(0, m)
					.sort((p, q) => p - q);
			},
		};
		known.set(name, a);
	}
	return a;
};
