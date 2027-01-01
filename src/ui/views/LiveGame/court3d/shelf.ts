// NUMBERS PUT BY (see putBy.ts): the long lists of a part of the game, end to
// end in one store the browser keeps outside this thread's memory - and there
// again the moment they are read. Whoever reads such a list asks first whether
// its holder's are `away`, and has them taken down.
//
// A SHELF IS ONE MAN'S IN ONE PART: his runs, his strides as each begins with
// them, or his steps (see runs.ts and KeptSteps) - so that one man looked up
// far from the play has his own few numbers read, not everybody's.
export type Shelved = { away?: Shelf };
export type Shelf = {
	of: Shelved & { legs?: Shelved };
	// (How long each of LISTS is, and where in the part's store they are.)
	lens: number[];
	at: number;
	bytes: number;
	part: { store: Blob };
	// (Taken down because they were read, not ahead of it: how often.)
	asked: number;
	// (Since when they are here.)
	since: number;
};

// (The widest numbers first, so that each list begins where its kind has to:
// a store is laid out in eights.)
const LISTS = {
	ends: new Float64Array(0),
	begins: new Float64Array(0),
	a: new Float64Array(0),
	nums: new Float64Array(0),
	odd: new Uint32Array(0),
	anims: new Uint16Array(0),
	bits: new Uint8Array(0),
	up: new Uint8Array(0),
} as const;
type Name = keyof typeof LISTS;
type Numbers = (typeof LISTS)[Name];
type Holder = Shelved & { [name in Name]?: Numbers };
const NAMES = Object.keys(LISTS) as Name[];
const WIDE = 8;
const holderOf = (of: Shelf["of"], name: Name): Holder | undefined =>
	name === "nums" || name === "up" ? of.legs : of;
// (Each of his lists: what has it, and its first byte from his first.)
const eachOf = (
	{ of, lens }: Shelf,
	f: (holder: Holder, name: Name, at: number, n: number) => void,
) => {
	let at = 0;
	NAMES.forEach((name, i) => {
		const n = lens[i]!;
		if (n > 0) {
			f(holderOf(of, name)!, name, at, n);
			at += n * LISTS[name].BYTES_PER_ELEMENT;
		}
	});
};

// (Only a worker has it: see putBy.ts.)
declare const FileReaderSync:
	| (new () => { readAsArrayBuffer: (b: Blob) => ArrayBuffer })
	| undefined;
export const shelvesHere = (): boolean => typeof FileReaderSync === "function";

export const readNow = (store: Blob): ArrayBuffer =>
	new FileReaderSync!().readAsArrayBuffer(store);

// Everybody's in a part, into one store: a shelf each, all of them still here.
export const shelve = (whose: Shelf["of"][], now: number): Shelf[] => {
	let bytes = 0;
	const part = {} as Shelf["part"];
	const shelves = whose.map((of): Shelf => {
		const lens = NAMES.map((name) => holderOf(of, name)?.[name]?.length ?? 0);
		const at = bytes;
		NAMES.forEach((name, i) => {
			bytes += lens[i]! * LISTS[name].BYTES_PER_ELEMENT;
		});
		const s = { of, lens, at, bytes: bytes - at, part, asked: 0, since: now };
		bytes = Math.ceil(bytes / WIDE) * WIDE;
		return s;
	});
	const all = new Uint8Array(bytes);
	for (const s of shelves) {
		eachOf(s, (holder, name, at) => {
			const list = holder[name]!;
			all.set(
				new Uint8Array(list.buffer, list.byteOffset, list.byteLength),
				s.at + at,
			);
		});
	}
	part.store = new Blob([all]);
	return shelves;
};
export const putAway = (s: Shelf) => {
	eachOf(s, (holder, name) => {
		holder[name] = LISTS[name];
		holder.away = s;
	});
};
export const isAway = (s: Shelf): boolean => s.of.away !== undefined;
// Each where it was, the very same numbers (`from`: where his first is in
// what was read).
const laidOut = (s: Shelf, read: ArrayBuffer, from: number, now: number) => {
	eachOf(s, (holder, name, at, n) => {
		holder[name] = new (LISTS[name].constructor as new (
			b: ArrayBuffer,
			at: number,
			n: number,
		) => Numbers)(read, from + at, n);
		holder.away = undefined;
	});
	s.since = now;
};
// (The longest anything read had to wait for its own, ms: for the 3D log.)
export const waited = { most: 0 };
// Read, and not there: now.
export const takeDown = (s: Shelf) => {
	const t0 = performance.now();
	const { at, bytes, part } = s;
	const read = readNow(part.store.slice(at, at + bytes));
	const now = performance.now();
	s.asked += 1;
	waited.most = Math.max(waited.most, now - t0);
	laidOut(s, read, 0, now);
};
// Ahead of being read: one man's, or all there are of a part's at once.
export const takeDownSoon = async (
	store: Blob,
	shelves: readonly Shelf[],
): Promise<void> => {
	const [one] = shelves;
	const own = shelves.length === 1 ? one : undefined;
	const read = await (
		own ? store.slice(own.at, own.at + own.bytes) : store
	).arrayBuffer();
	const now = performance.now();
	for (const s of shelves) {
		if (isAway(s)) {
			laidOut(s, read, own ? 0 : s.at, now);
		}
	}
};
// (One that stays as the rest of his part is put by: in memory of his own, not
// held in with all of theirs.)
export const onHisOwn = (s: Shelf) => {
	eachOf(s, (holder, name) => {
		const list = holder[name]!;
		if (list.buffer.byteLength > s.bytes) {
			holder[name] = list.slice();
		}
	});
};
