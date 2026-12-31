import type { Part, Tone } from "./lines.ts";

// HOW EACH TEAM TALKS. A front office has a way of speaking, and keeps it:
// what it says first, how long it goes on, and which of two ways it says a
// thing. Every team has a first and a second tone, no two of a 30-team league
// the same pair, so the same reason comes out differently in Utah and in
// Miami - and Utah sounds like Utah in March and in July.

export type Voice = {
	tone: Tone;
	second: Tone;
	// Sentences, for a deal that matters.
	length: number;
	// What it says first, and in what order.
	order: readonly Part[];
	// What it is quicker, or slower, to bring up.
	cares: Partial<Record<Part, number>>;
};

const TONES: readonly Tone[] = [
	"plain",
	"warm",
	"careful",
	"blunt",
	"numbers",
	"hoops",
];

const REASON_FIRST: readonly Part[] = [
	"why",
	"him",
	"who",
	"fit",
	"terms",
	"got",
	"also",
	"price",
	"people",
	"next",
];
const PLAYER_FIRST: readonly Part[] = [
	"who",
	"fit",
	"him",
	"why",
	"terms",
	"got",
	"also",
	"price",
	"next",
	"people",
];
const PEOPLE_FIRST: readonly Part[] = [
	"people",
	"him",
	"why",
	"who",
	"fit",
	"got",
	"also",
	"terms",
	"price",
	"next",
];
const RETURN_FIRST: readonly Part[] = [
	"why",
	"got",
	"also",
	"who",
	"fit",
	"terms",
	"him",
	"price",
	"next",
	"people",
];

const MANNER: Record<
	Tone,
	{
		length: number;
		orders: readonly (readonly Part[])[];
		cares: Voice["cares"];
	}
> = {
	plain: { length: 3, orders: [REASON_FIRST, PLAYER_FIRST], cares: {} },
	warm: {
		length: 4,
		orders: [PEOPLE_FIRST, PLAYER_FIRST],
		cares: { people: 1.7, terms: 0.8, price: 0.8 },
	},
	careful: {
		length: 3,
		orders: [REASON_FIRST, RETURN_FIRST],
		cares: { price: 1.2, next: 1.1 },
	},
	blunt: {
		length: 3,
		orders: [REASON_FIRST, PLAYER_FIRST],
		cares: { people: 0.6, also: 0.8 },
	},
	numbers: {
		length: 4,
		orders: [REASON_FIRST, RETURN_FIRST],
		cares: { terms: 1.4, price: 1.4, got: 1.1, people: 0.6 },
	},
	hoops: {
		length: 3,
		orders: [PLAYER_FIRST, REASON_FIRST],
		cares: { fit: 1.6, who: 1.2, terms: 0.7, price: 0.8 },
	},
};

export const voiceOf = (tid: number): Voice => {
	// Each run of six teams has every first tone, in an order of its own; each
	// run of 30 every pair.
	const run = Math.floor(tid / 6);
	const first = (tid * 5 + run) % 6;
	const second = (first + 1 + (run % 5)) % 6;
	const tone = TONES[first]!;
	const { length, orders, cares } = MANNER[tone];
	return {
		tone,
		second: TONES[second]!,
		length,
		order: orders[run % orders.length]!,
		cares,
	};
};
