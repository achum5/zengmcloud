import {
	EVEN,
	EVEN_WEIGHT,
	PackedRowError,
	ask,
	bit1,
	bit3,
	letters,
	line,
	mix,
	pick,
	placeIn,
	plainBits,
	prob,
	signedNumber,
	weights,
	wholeNumber,
	writing,
} from "./coder.ts";

// WHAT A PACKED ROW SAYS (see packRow.ts), told through the coder: a row is
// walked value by value, and each is guessed from what came before it in the
// row - the last time the same things were said just before, what this column
// had last. The same walk writes a row and reads one: `value` is what is there
// when writing, and nothing when reading.
//
// As coder.ts: nothing here may change what is written or read.

// Weights of the coder's guesses, one set (wholeNumber: two) for each thing
// told. (1 and 2 are the letters'.)
const SMALL_NUMBER = 4;
const RECENT_PLACE = 6;
const BIG_NUMBER = 8;
const VALUE_PLACE = 10;
const DECIMAL = 12;
const NEAR_NUMBER = 14;
const GUESSED = 16; // to 19
const WHOLE_PART = 20;
const SAME_SHAPE = 22;
const NEW_SHAPE = 23;
const NUM_KEYS = 24;
const SHAPE_PLACE = 26;
const CLOCKS = 27;
const LENGTH = 28;
const SHOT_CLOCK = 29;
const SHOT_CLOCK_OFF = 30; // and 31

// ---------------------------------------------------------------- Values

// Whole numbers stand for themselves (odd), everything else for its place in
// the list of values met so far (even).
let values: unknown[] = [];
let places = new Map<unknown, number>();
const FIRST_VALUES = [
	undefined,
	null,
	true,
	false,
	-0,
	Number.NaN,
	Infinity,
	-Infinity,
];
const NOT_MET = 0x7ffffffe;
const MOST = 2 ** 30;
// (Those of the rows learned from: never added to.)
let firstPlaces = new Map<unknown, number>();

const markOf = (v: unknown): number => {
	if (typeof v === "number") {
		if ((v | 0) === v && v < MOST && v >= -MOST) {
			return Object.is(v, -0) ? 8 : (v << 1) | 1;
		}
		if (Number.isNaN(v)) {
			return 10;
		}
		if (v === Infinity) {
			return 12;
		}
		if (v === -Infinity) {
			return 14;
		}
	} else if (v === undefined) {
		return 0;
	} else if (v === null) {
		return 2;
	} else if (v === true) {
		return 4;
	} else if (v === false) {
		return 6;
	}
	const place = firstPlaces.get(v) ?? places.get(v);
	return place === undefined ? NOT_MET : place << 1;
};
const valueOf = (mark: number): unknown =>
	mark & 1 ? mark >> 1 : values[mark >> 1];
const newMark = (v: unknown) => {
	const place = values.length;
	values.push(v);
	places.set(v, place);
	return place << 1;
};
// (One just read: if it had been met, its place would have been told.)
const markRead = (v: unknown) => {
	if (markOf(v) !== NOT_MET) {
		throw new PackedRowError("broken");
	}
	return newMark(v);
};

// The larger whole numbers last met (players' ids, mostly), newest first.
const MOST_RECENT = 64;
const RECENT_FROM = 32;
const recent = new Int32Array(MOST_RECENT);
let numRecent = 0;
const meetAgain = (place: number, mark: number) => {
	for (let i = place; i > 0; i--) {
		recent[i] = recent[i - 1]!;
	}
	recent[0] = mark;
};
const recentPlace = (mark: number) => {
	for (let i = 0; i < numRecent; i++) {
		if (recent[i] === mark) {
			return i;
		}
	}
	return -1;
};
const meet = (mark: number) => {
	if (numRecent < MOST_RECENT) {
		numRecent += 1;
	}
	meetAgain(numRecent - 1, mark);
};

// ---------------------------------------------------------------- Fractions

const TENS = [1, 10, 100, 1000, 10_000];
const float = new Float64Array(1);
const halves = new Uint32Array(float.buffer);

// How many steps (the smallest there are) one fraction is from another.
const stepsFrom = (v: number, from: number): number | undefined => {
	float[0] = v;
	const upper = halves[1]!;
	const lower = halves[0]!;
	float[0] = from;
	const steps = (upper - halves[1]!) * 2 ** 32 + (lower - halves[0]!);
	return steps < 2 ** 24 && steps > -(2 ** 24) ? steps : undefined;
};
const stepped = (from: number, steps: number) => {
	float[0] = from;
	let lower = halves[0]! + steps;
	let upper = halves[1]!;
	if (lower < 0) {
		lower += 2 ** 32;
		upper -= 1;
	} else if (lower >= 2 ** 32) {
		lower -= 2 ** 32;
		upper += 1;
	}
	halves[0] = lower;
	halves[1] = upper;
	return float[0]!;
};

// The whole part the last fraction under each name had.
const wholes = new Int32Array(1024);

const fraction = (path: number, name: number, v: number): number => {
	const size = Math.abs(v);
	const kind = pick(
		mix(path, 81),
		(size >= 1 && size < 65_536 ? 1 : 0) + (v < 0 ? 2 : 0),
		2,
	);
	const lowerHalf = () => {
		const lower = halves[0]!;
		const first = plainBits(lower & 0xffffff, 24);
		return first + plainBits(lower >>> 24, 8) * 2 ** 24;
	};
	if (kind & 1) {
		// The whole part, by how far it is from the last one; then the rest as it is
		const slot = (name ^ (name >>> 12)) & 1023;
		const hash = mix(path, 82);
		const l = line(hash);
		ask(l, l, line(mix(name, 83)));
		const whole =
			wholes[slot]! -
			signedNumber(WHOLE_PART, hash, wholes[slot]! - Math.floor(size));
		if (whole < 1 || whole >= 65_536) {
			throw new PackedRowError("broken");
		}
		wholes[slot] = whole;
		const count = Math.clz32(whole) - 11;
		float[0] = size;
		const lower = lowerHalf();
		const upper = plainBits(halves[1]! & ((1 << count) - 1), count);
		float[0] = whole;
		halves[0] = lower;
		halves[1] = halves[1]! | upper;
	} else {
		float[0] = size;
		const e0 = pick(mix(path, 84), halves[1]! >>> 27, 4);
		const e1 = pick(mix(mix(path, 85), e0), (halves[1]! >>> 24) & 7, 3);
		const e2 = pick(
			mix(mix(path, 86), e0 * 8 + e1),
			(halves[1]! >>> 20) & 15,
			4,
		);
		const upper = plainBits(halves[1]! & 0xfffff, 20);
		const lower = lowerHalf();
		halves[1] = e0 * 2 ** 27 + e1 * 2 ** 24 + e2 * 2 ** 20 + upper;
		halves[0] = lower;
	}
	return kind & 2 ? -float[0]! : float[0]!;
};

// ---------------------------------------------------------------- The clocks

// A game's events say the time over and over: `clock`, `shotClock`, and the
// minutes each man on the floor is given (`amt`) once a possession is over,
// which are what the clock has run since the last time. A reckoning that
// doesn't hold costs a few bits, nothing else.
let CLOCK = 0;
let SHOT = 0;
let AMOUNT = 0;
let clock = 0;
let clockThen = 0;
let shot = 0;
let shotAt = 0;
let shotThen = 0;
// (The words said so far where a value is told.)
let wordsHere = 0;

const reckoned = (
	path: number,
	name: number,
	above: number,
	v: unknown,
	mark: number,
): number => {
	const hash = mix(path, 101);
	if (name === SHOT) {
		// In tenths, from the last one and what the clock has run since
		const tenths =
			writing && typeof v === "number" && v < 6000 && v > -6000
				? Math.round(v * 10)
				: 0;
		if (
			!bit1(
				line(hash),
				1,
				writing && tenths / 10 === v && !Object.is(v, -0) ? 1 : 0,
			)
		) {
			return NOT_MET;
		}
		const same = shotThen === clockThen;
		const reckoning = Math.round(
			same ? shot * 10 - (shotAt - clock) * 10 : 240 - (clockThen - clock) * 10,
		);
		const from = reckoning > -60_000 && reckoning < 60_000 ? reckoning | 0 : 0;
		const h = mix(hash, same ? 1 : 2);
		ask(line(h), line(mix(h, above)), line(mix(h, wordsHere)));
		let off = tenths - from;
		if (bit3(SHOT_CLOCK, 0, off === 0 ? 1 : 0)) {
			off = 0;
		} else {
			const up = bit3(SHOT_CLOCK, 1, off > 0 ? 1 : 0);
			ask(line(h + 3), line(mix(h + 4, above)), line(h + 5 + up));
			off = wholeNumber(SHOT_CLOCK_OFF, up ? off - 1 : -off - 1) + 1;
			if (!up) {
				off = -off;
			}
		}
		if (writing) {
			return mark === NOT_MET ? newMark(v) : mark;
		}
		const got = (from + off) / 10;
		const met = markOf(got);
		return met === NOT_MET ? newMark(got) : met;
	}

	ask(line(hash), line(mix(hash, above)), line(mix(hash, wordsHere)));
	const now = markOf(clock);
	if (now !== NOT_MET && bit3(CLOCKS, 2, mark === now ? 1 : 0)) {
		return now;
	}
	if (
		!bit3(
			CLOCKS,
			3,
			writing && mark === NOT_MET && typeof v === "number" ? 1 : 0,
		)
	) {
		return NOT_MET;
	}
	const got = fraction(path, name, v as number);
	return writing ? newMark(v) : markRead(got);
};

// ---------------------------------------------------------------- One value

// A value nobody guessed. path: where in the row it is. name: the last name on
// the way there. above: the words of the row before. before: the size of the
// value before it. scale: that of the last fraction before it.
const newValue = (
	path: number,
	name: number,
	above: number,
	before: number,
	scale: number,
	v: unknown,
	mark: number,
): number => {
	let kind = 0;
	let digits = 1;
	let place = 0;
	const near =
		name === AMOUNT && clockThen > clock ? (clockThen - clock) / 60 : 0;
	if (writing) {
		if (mark & 1) {
			place = mark >= 0 && mark < 2 * RECENT_FROM ? -1 : recentPlace(mark);
			kind = place >= 0 ? 2 : mark >= 0 && mark < 512 ? 0 : 1;
		} else if (mark !== NOT_MET) {
			kind = 3;
		} else if (typeof v === "string") {
			kind = 6;
		} else {
			kind = 5;
			if (near > 0 && stepsFrom(v as number, near) !== undefined) {
				kind = 7;
			} else {
				for (; digits <= 4; digits++) {
					const n = Math.round((v as number) * TENS[digits]!);
					if (n < MOST && n > -MOST && n / TENS[digits]! === v) {
						kind = 4;
						break;
					}
				}
			}
		}
	}
	kind = pick(mix(path, above + 31), kind, 3);
	switch (kind) {
		case 0: {
			// A small whole number
			ask(
				line(mix(path, 41)),
				line(mix(mix(path, 42), before)),
				line(mix(mix(path, 43), scale)),
			);
			const got = (wholeNumber(SMALL_NUMBER, mark >> 1) << 1) | 1;
			if (got >= 2 * RECENT_FROM) {
				meet(got);
			}
			return got;
		}
		case 1: {
			// Any other
			const h = mix(path, 54);
			ask(line(h), line(mix(name, 55)), line(mix(h, above)));
			const got = (signedNumber(BIG_NUMBER, h, mark >> 1) << 1) | 1;
			meet(got);
			return got;
		}
		case 2: {
			// One of the last ones
			ask(
				line(mix(name, 51)),
				line(mix(mix(path, 52), above)),
				line(mix(mix(path, 53), Math.min(numRecent, 12))),
			);
			place = wholeNumber(RECENT_PLACE, place);
			if (place >= numRecent) {
				throw new PackedRowError("broken");
			}
			const got = recent[place]!;
			meetAgain(place, got);
			return got;
		}
		case 3:
			// A word or fraction met before
			return (
				placeIn(
					VALUE_PLACE,
					values.length,
					mix(name, 61),
					mix(mix(path, 62), before),
					mix(path, 63),
					mark >> 1,
				) << 1
			);
		case 4: {
			// So many tenths, hundredths...
			digits = 1 + pick(mix(path, 91), digits - 1, 2);
			const h = mix(path, 92 + digits);
			ask(line(h), line(mix(h, before)), line(mix(h, above)));
			const n = signedNumber(
				DECIMAL,
				h,
				writing ? Math.round((v as number) * TENS[digits]!) : 0,
			);
			return writing ? newMark(v) : markRead(n / TENS[digits]!);
		}
		case 5: {
			const got = fraction(path, name, v as number);
			return writing ? newMark(v) : markRead(got);
		}
		case 6: {
			const got = letters(v as string);
			return writing ? newMark(v) : markRead(got);
		}
		default: {
			// The clock's minutes, but for the last digits of the sum
			const h = mix(path, 95);
			const l = line(h);
			ask(l, l, l);
			const steps = signedNumber(
				NEAR_NUMBER,
				h,
				writing ? stepsFrom(v as number, near)! : 0,
			);
			return writing ? newMark(v) : markRead(stepped(near, steps));
		}
	}
};

// What came last after the same things, whatever those are (a hash), and how
// many times in a row that has held.
const GUESS_BITS = 15;
const guesses = new Int32Array(1 << GUESS_BITS);
const streaks = new Uint8Array(1 << GUESS_BITS);
// Whether guessing has paid off, by where in the row: a column of numbers all
// different is told straight away.
const luck = new Int8Array(4096);

const slotOf = (hash: number) => (hash ^ (hash >>> 12)) & (guesses.length - 1);
const remember = (slot: number, mark: number) => {
	if (guesses[slot] === mark) {
		if (streaks[slot]! < 7) {
			streaks[slot]! += 1;
		}
	} else {
		guesses[slot] = mark;
		streaks[slot] = 0;
	}
};

// after0, after1, after2: what it comes after (hashes), the most telling first.
const single = (
	path: number,
	name: number,
	after0: number,
	after1: number,
	after2: number,
	above: number,
	before: number,
	scale: number,
	v: unknown,
): number => {
	let mark = writing ? markOf(v) : NOT_MET;
	if (name === SHOT || name === CLOCK) {
		const got = reckoned(path, name, above, v, mark);
		if (got !== NOT_MET) {
			return got;
		}
	}

	const lucky = (path ^ (path >>> 9)) & 4095;
	const s3 = slotOf(mix(path, 13));
	const g3 = guesses[s3]!;
	if (luck[lucky]! < -5) {
		mark = newValue(path, name, above, before, scale, v, mark);
		if (mark === g3) {
			luck[lucky]! += 1;
		} else if (luck[lucky]! > -8) {
			luck[lucky]! -= 1;
		}
		guesses[s3] = mark;
		return mark;
	}

	const s0 = slotOf(after0);
	const s1 = slotOf(after1);
	const s2 = slotOf(after2);
	const g0 = guesses[s0]!;
	const g1 = guesses[s1]!;
	const g2 = guesses[s2]!;
	const l1 = line(after1 + 7);
	const l2 = line(after2 + 9);
	let right = false;
	let tried = 0;
	if (g0 !== NOT_MET) {
		tried = 1;
		ask(line(mix(path + streaks[s0]!, above)), l1, l2);
		if (bit3(GUESSED, 0, mark === g0 ? 1 : 0)) {
			mark = g0;
			right = true;
		}
	}
	if (!right && g1 !== NOT_MET && g1 !== g0) {
		tried += 2;
		ask(line(mix(path + 100 + streaks[s1]! * 4 + tried, above)), l1, l2);
		if (bit3(GUESSED + 1, 1, mark === g1 ? 1 : 0)) {
			mark = g1;
			right = true;
		}
	}
	if (!right && g2 !== NOT_MET && g2 !== g0 && g2 !== g1) {
		tried += 4;
		ask(line(mix(path + 200 + streaks[s2]! * 8 + tried, above)), l1, l2);
		if (bit3(GUESSED + 2, 2, mark === g2 ? 1 : 0)) {
			mark = g2;
			right = true;
		}
	}
	if (!right && g3 !== NOT_MET && g3 !== g0 && g3 !== g1 && g3 !== g2) {
		tried += 8;
		ask(line(mix(path + 400 + streaks[s3]! * 16 + tried, above)), l1, l2);
		if (bit3(GUESSED + 3, 3, mark === g3 ? 1 : 0)) {
			mark = g3;
			right = true;
		}
	}
	if (right) {
		if (luck[lucky]! < 8) {
			luck[lucky]! += 1;
		}
	} else {
		if (tried !== 0) {
			luck[lucky]! -= 1;
		}
		mark = newValue(path, name, above, before, scale, v, mark);
	}
	remember(s0, mark);
	remember(s1, mark);
	remember(s2, mark);
	remember(s3, mark);
	return mark;
};

// ---------------------------------------------------------------- Shapes

const SINGLE = 0;
const OBJECT = 1;
const LIST = 2;
// An object by number: { 12: ..., 40: ... }
const NUMBERED = 3;
// (Added to the kind of a part told after the rest of the row.)
const LATER = 4;

const isNumber = (key: string) => {
	const c = key.charCodeAt(0);
	return c >= 48 && c <= 57 && key.length < 9 && String(+key) === key;
};
const kindOf = (v: unknown): number => {
	if (typeof v !== "object" || v === null) {
		return SINGLE;
	}
	if (Array.isArray(v)) {
		return LIST;
	}
	let any = false;
	for (const key in v) {
		if (!isNumber(key)) {
			return OBJECT;
		}
		any = true;
	}
	return any ? NUMBERED : OBJECT;
};

// A long list is told after everything else (packRow.ts): long, in values.
const LONG = 24;
const countValues = (v: unknown, upTo: number): number => {
	if (typeof v !== "object" || v === null) {
		return 1;
	}
	let count = 0;
	for (const key in v) {
		count += countValues((v as any)[key], upTo - count);
		if (count >= upTo) {
			break;
		}
	}
	return count;
};
const isLong = (v: any, kind: number) =>
	(kind === LIST ? v.length > 4 : kind === NUMBERED) &&
	countValues(v, LONG) >= LONG;

type Shape = { keys: string[]; hashes: number[]; kinds: number[] };
let shapes: Shape[] = [];
let shapePlaces = new Map<string, number>();
let firstShapePlaces = new Map<string, number>();

const hashes = new Map<string, number>();
const hashOf = (key: string) => {
	let hash = hashes.get(key);
	if (hash === undefined) {
		hash = 0x1234567;
		for (let i = 0; i < key.length; i++) {
			hash = mix(hash, key.charCodeAt(i));
		}
		if (hashes.size > 5000) {
			hashes.clear();
		}
		hashes.set(key, hash);
	}
	return hash;
};

// A part told after the rest of the row: where it goes, and what it is.
export type Later = {
	parent: any;
	key: string;
	kind: number;
	path: number;
	name: number;
	value: any;
};
let later: Later[] = [];
// (While what goes before is told.)
let first = true;

const shapeOf = (
	path: number,
	lately: number,
	above: number,
	v: any,
): Shape => {
	let place = -1;
	let keys: string[] = [];
	const kinds: number[] = [];
	let id = "";
	if (writing) {
		keys = Object.keys(v);
		for (const key of keys) {
			let kind = kindOf(v[key]);
			if (first && isLong(v[key], kind)) {
				kind += LATER;
			}
			kinds.push(kind);
			id += `${kind}${key}\n`;
		}
		place = firstShapePlaces.get(id) ?? shapePlaces.get(id) ?? -1;
	}

	const slot = slotOf(mix(mix(path, 21), lately));
	const guess = guesses[slot]!;
	if (guess !== NOT_MET) {
		ask(
			line(mix(path + 300 + streaks[slot]!, above)),
			line(mix(mix(path, 22), lately)),
			line(mix(path, 23)),
		);
		if (bit3(SAME_SHAPE, 0, place === guess ? 1 : 0)) {
			remember(slot, guess);
			return shapes[guess]!;
		}
	}

	const h0 = mix(path, 24);
	const h1 = mix(mix(path, 25), above);
	const h2 = mix(mix(path, 26), lately);
	ask(line(h0), line(h1), line(h2));
	if (bit3(NEW_SHAPE, 1, place < 0 ? 1 : 0)) {
		const l = line(mix(path, 28));
		ask(line(27), l, l);
		const count = wholeNumber(NUM_KEYS, keys.length);
		const shape: Shape = { keys: [], hashes: [], kinds: [] };
		id = "";
		let last = path;
		for (let i = 0; i < count; i++) {
			const key = valueOf(
				single(
					941,
					941,
					mix(last, 942),
					mix(last, 943),
					mix(last, 944),
					0,
					0,
					0,
					keys[i],
				),
			) as string;
			const hash = hashOf(key);
			const kind = pick(mix(hash, 29), kinds[i]!, 3);
			shape.keys.push(key);
			shape.hashes.push(hash);
			shape.kinds.push(kind);
			id += `${kind}${key}\n`;
			last = hash;
		}
		place = shapes.length;
		shapes.push(shape);
		shapePlaces.set(id, place);
	} else {
		place = placeIn(SHAPE_PLACE, shapes.length, h0, h1, h2, place);
	}
	remember(slot, place);
	return shapes[place]!;
};

// ---------------------------------------------------------------- The walk

// What was told last, for whatever comes after it: all of it (a hash), only its
// words, and how big a number it was.
let lastAll = 0;
let lastWords = 0;
let lastSize = 0;
const NO_WORDS = -1;
const A_FRACTION = -2;

const sizeOf = (n: number) =>
	n > 20 ? 21 + (Math.clz32(n) >> 1) : n < 0 ? 22 : n;

const value = (
	path: number,
	name: number,
	aboveAll: number,
	above: number,
	lately: number,
	all: number,
	words: number,
	before: number,
	scale: number,
	v: unknown,
): unknown => {
	wordsHere = words;
	const mark = single(
		path,
		name,
		mix(mix(mix(path, 11), all), aboveAll),
		mix(mix(mix(path, 12), lately), words),
		mix(mix(path, 14), lastAll),
		above,
		before,
		scale,
		v,
	);
	const got = valueOf(mark);
	if (typeof got !== "number") {
		lastAll = mark;
		lastWords = mark;
		lastSize = 128 + (mark & 0xffff);
		return got;
	}
	lastWords = NO_WORDS;
	if (mark & 1) {
		lastAll = mark;
		lastSize = sizeOf(got);
	} else {
		lastAll = A_FRACTION;
		lastSize = 64 + Math.min(20, Math.abs(got) >> 2);
	}
	if (name === CLOCK) {
		clock = got;
	} else if (name === SHOT) {
		shot = got;
		shotAt = clock;
		shotThen = clockThen;
	} else if (name === AMOUNT && !(mark & 1)) {
		clockThen = clock;
	}
	return got;
};

// A long list of whole numbers is often a table written out, so many to a row,
// and some of its columns only go up.
const TABLE_FROM = 9;
const MOST_COLUMNS = 24;
const columnsOf = (v: any[]): number => {
	for (const x of v) {
		if ((x | 0) !== x || x >= MOST / 2 || x <= -MOST / 2 || Object.is(x, -0)) {
			return 0;
		}
	}
	const looked = Math.min(v.length, 1024);
	let best = 1;
	let least = Infinity;
	for (let wide = 1; wide <= MOST_COLUMNS && wide * 3 <= looked; wide++) {
		let room = wide * 6;
		for (let i = 0; i < looked; i++) {
			const by = i < wide ? v[i] : v[i] - v[i - wide];
			room += by === 0 ? 0.3 : 2 + 1.6 * (32 - Math.clz32(by < 0 ? -by : by));
		}
		if (room < least) {
			least = room;
			best = wide;
		}
	}
	return best;
};
const table = (
	path: number,
	name: number,
	count: number,
	v: any[],
): number[] | undefined => {
	const told = writing ? columnsOf(v) : 0;
	const over15 = pick(mix(path, 110), told >> 4, 1);
	const wide = over15 * 16 + pick(mix(path, 111 + over15), told & 15, 4);
	if (wide === 0) {
		return undefined;
	}
	const hash = mix(path, wide);
	const goesUp: number[] = [];
	for (let column = 0; column < wide; column++) {
		let up = 1;
		if (writing) {
			for (let i = column + wide; i < count; i += wide) {
				if (v[i] < v[i - wide]) {
					up = 0;
					break;
				}
			}
		}
		goesUp.push(pick(mix(hash, 112 + column), up, 1));
	}

	const got: number[] = [];
	let row = 0;
	let rowBefore = 0;
	lastAll = 0;
	lastSize = 0;
	for (let i = 0; i < count; i++) {
		const column = i % wide;
		if (column === 0) {
			rowBefore = row;
			row = 0;
		}
		const over = i < wide ? 0 : writing ? v[i - wide] : got[i - wide]!;
		const up = goesUp[column] === 1 && i >= wide;
		const here = mix(hash, 200 + column) + (up ? 1 : 0);
		const mark = single(
			here,
			up ? here : name,
			mix(mix(here, 13), mix(row, rowBefore)),
			mix(mix(here, 14), row),
			mix(mix(here, 15), lastAll),
			0,
			lastSize,
			column,
			writing ? (up ? v[i] - over : v[i]) : undefined,
		);
		if (!(mark & 1)) {
			throw new PackedRowError("broken");
		}
		lastAll = mark;
		lastSize = sizeOf(mark >> 1);
		row = mix(row, mark);
		if (!writing) {
			got.push((mark >> 1) + (up ? over : 0));
		}
	}
	lastAll = mix(row, rowBefore);
	lastWords = NO_WORDS;
	lastSize = 0;
	return got;
};

// aboveAll, above, lately: of the thing before the one this is in, all of it,
// its words, and the words of the last three. all, words: what has been told of
// the one this is in.
const walk = (
	kind: number,
	path: number,
	name: number,
	aboveAll: number,
	above: number,
	lately: number,
	all: number,
	words: number,
	before: number,
	scale: number,
	v: any,
): any => {
	if (kind === SINGLE) {
		return value(
			path,
			name,
			aboveAll,
			above,
			lately,
			all,
			words,
			before,
			scale,
			v,
		);
	}

	if (kind === OBJECT) {
		const { keys, hashes, kinds } = shapeOf(path, lately, above, v);
		const got: any = writing ? v : {};
		let allHere = mix(keys.length, hashes[0] ?? 0);
		let wordsHere = allHere;
		let scaleHere = 0;
		lastAll = 0;
		lastSize = 0;
		for (let i = 0; i < keys.length; i++) {
			const key = keys[i]!;
			const hash = hashes[i]!;
			const kindHere = kinds[i]!;
			const pathHere = mix(path, hash);
			if (kindHere >= LATER) {
				later.push({
					parent: got,
					key,
					kind: kindHere - LATER,
					path: pathHere,
					name: hash,
					value: writing ? v[key] : undefined,
				});
				if (!writing) {
					got[key] = undefined;
				}
				continue;
			}
			const part = walk(
				kindHere,
				pathHere,
				hash,
				aboveAll,
				above,
				lately,
				allHere,
				wordsHere,
				lastSize,
				scaleHere,
				writing ? v[key] : undefined,
			);
			if (!writing) {
				got[key] = part;
			}
			allHere = mix(allHere, lastAll);
			if (lastWords !== NO_WORDS) {
				wordsHere = mix(wordsHere, lastWords);
			}
			if (lastAll === A_FRACTION) {
				scaleHere = lastSize;
			}
		}
		lastAll = allHere;
		lastWords = wordsHere;
		lastSize = 0;
		return got;
	}

	ask(
		line(mix(path, 15)),
		line(mix(mix(path, 16), all)),
		line(mix(mix(path, 17), before)),
	);
	const keys = writing && kind === NUMBERED ? Object.keys(v) : undefined;
	const count = wholeNumber(LENGTH, writing ? (keys ?? v).length : 0);
	// What the things in it are, if they're all the same (4: not)
	let kinds = 4;
	if (count > 0) {
		if (writing) {
			kinds = kindOf(v[keys ? keys[0]! : 0]);
			for (let i = 1; i < count; i++) {
				if (kindOf(v[keys ? keys[i]! : i]) !== kinds) {
					kinds = 4;
					break;
				}
			}
		}
		kinds = pick(mix(path, 18), kinds, 3);
		if (kinds > 4) {
			throw new PackedRowError("broken");
		}
	}
	const inside = mix(path, kind);
	if (kind === LIST && kinds === SINGLE && count >= TABLE_FROM) {
		const got = table(inside, name, count, v);
		if (got) {
			return writing ? v : got;
		}
	}

	const got: any = writing ? v : kind === LIST ? [] : {};
	let aboveAllHere = 1;
	let aboveHere = 0;
	let latelyHere = 0;
	let words1 = 0;
	let words2 = 0;
	let allHere = mix(count, 19);
	let wordsHere = allHere;
	lastAll = 0;
	lastSize = 0;
	for (let i = 0; i < count; i++) {
		let key = i;
		if (kind === NUMBERED) {
			key = valueOf(
				single(
					mix(path, 31),
					31,
					mix(mix(path, 32), lastAll),
					mix(mix(path, 33), lastAll),
					mix(mix(path, 34), lastAll),
					0,
					0,
					0,
					writing ? +keys![i]! : 0,
				),
			) as number;
		}
		const kindHere =
			kinds === 4
				? pick(mix(path, 35), writing ? kindOf(v[key]) : 0, 2)
				: kinds;
		const place = count <= 8 ? i : 9;
		const part = walk(
			kindHere,
			inside,
			name,
			aboveAllHere,
			aboveHere,
			latelyHere,
			place,
			place,
			lastSize,
			lastSize,
			writing ? v[key] : undefined,
		);
		if (!writing) {
			got[key] = part;
		}
		aboveAllHere = mix(lastAll, 36);
		latelyHere = mix(mix(words2, words1), lastWords);
		words2 = words1;
		words1 = lastWords;
		aboveHere = lastWords === NO_WORDS ? 0 : lastWords & 0xffffff;
		allHere = mix(allHere, lastAll);
		if (lastWords !== NO_WORDS) {
			wordsHere = mix(wordsHere, lastWords);
		}
	}
	lastAll = allHere;
	lastWords = wordsHere;
	lastSize = 0;
	return got;
};

// ---------------------------------------------------------------- A row

const forgetRow = () => {
	numRecent = 0;
	wholes.fill(0);
	clock = 0;
	clockThen = 0;
	shot = 0;
	shotAt = 0;
	shotThen = 0;
	lastAll = 0;
	lastWords = 0;
	lastSize = 0;
	later = [];
	CLOCK = hashOf("clock");
	SHOT = hashOf("shotClock");
	AMOUNT = hashOf("amt");
};

// Knowing nothing.
export const unlearn = () => {
	prob.fill(EVEN);
	weights.fill(EVEN_WEIGHT);
	guesses.fill(NOT_MET);
	streaks.fill(0);
	luck.fill(0);
	values = [...FIRST_VALUES];
	places = new Map();
	firstPlaces = new Map();
	shapes = [];
	shapePlaces = new Map();
	firstShapePlaces = new Map();
	forgetRow();
};

// What is known now, to be known again before each row. Nothing learned from a
// row is kept for the next: any row can be read without the others.
export const learned = () => {
	const kept = [prob, weights, guesses, streaks, luck].map((list) => ({
		list,
		copy: list.slice(),
	}));
	firstPlaces = places;
	places = new Map();
	firstShapePlaces = shapePlaces;
	shapePlaces = new Map();
	const numValues = values.length;
	const numShapes = shapes.length;
	return () => {
		for (const { list, copy } of kept) {
			list.set(copy);
		}
		values.length = numValues;
		shapes.length = numShapes;
		places.clear();
		shapePlaces.clear();
		forgetRow();
	};
};

// The row but for its long lists, which come back apart; then those.
export const tellFirst = (row: any): { row: any; later: Later[] } => {
	forgetRow();
	first = true;
	const got = walk(OBJECT, 1, 1, 0, 0, 0, 0, 0, 0, 0, row);
	first = false;
	return { row: got, later };
};
export const tellLater = (parts: Later[]): any[] =>
	parts.map(({ kind, path, name, value }) =>
		walk(kind, path, name, 0, 0, 0, 0, 0, 0, 0, value),
	);
