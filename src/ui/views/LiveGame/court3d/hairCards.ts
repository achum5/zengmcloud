import type { GrownEar } from "./hairGrown.ts";
import type { Scalp } from "./hairMass.ts";
import { hairUnder, type Strap } from "./headStrap.ts";

// HIS HAIR IN CARDS, as games draw hair (a groom of real strands, baked
// onto strips that follow its locks - see tools/hair/README.md): each cut
// groomed once on a man's skull, its strands rendered into a picture of
// locks, and its cards laid over his scalp the way it is combed - each a
// strip from its root out to where the cut ends, lying over the ones
// under it like shingles. On each man's head they are laid onto his own
// skull (as far off it as on the skull they were groomed on), only where
// his hair grows (his hairline his own, his drawing's).
//
// A card's points: which way from the middle of the skull (see hairMass.ts
// scalpOf), how far off the skull, and where on the picture of its locks
// (across, root to tip). Each card a grid of them: so many rows root to
// tip, so many across.

export type CardsLod = {
	cards: number;
	rows: number;
	across: number;
	// (Seven numbers a point: the way out of him, x y z; how far off his
	// skull; across the picture, down it; how far out of his hair, 0 at
	// his scalp, 1 where it is cut.)
	pts: Float32Array;
};
export type CardsKit = { lods: CardsLod[]; tiles: number };
const PER = 7;
// (A point of long hair hanging off his head is marked as further out of
// his hair than its top: 1.2 in the shade of the rest of it, to 1.9 out in
// the light - see tools/hair/groom_long.py.)
export const HANGING = 1.15;

// Its file: "HCD2", how many of its meshes, how many pictures of locks
// side by side; each mesh, how many cards, rows, across, then its points
// (seven 16-bit numbers each: the way out of him / 32767, how far off his
// skull * 64, across the picture and down it / 32767, how far out of his
// hair / 16384). ("HCD3": how far off his skull * 32 - long hair hanging
// far down him.)
// (`hangs`: a cut with hair hanging down off his head. Any other's ends are
// a little past where it is cut, some more than others, its groom has them -
// marked past HANGING too, they were shaded as long hair's insides: dark
// flakes all over a short cut, 2026-12-22 - so no further out of his hair
// than its top.)
export const parseCards = (
	buf: ArrayBuffer,
	hangs = true,
): CardsKit | undefined => {
	const v = new DataView(buf);
	const magic = buf.byteLength < 8 ? 0 : v.getUint32(0, true);
	if (magic !== 0x32444348 && magic !== 0x33444348) {
		return;
	}
	const off = magic === 0x33444348 ? 32 : 64;
	const n = v.getUint16(4, true);
	const tiles = v.getUint16(6, true);
	let o = 8;
	const lods: CardsLod[] = [];
	for (let l = 0; l < n; l++) {
		const cards = v.getUint16(o, true);
		const rows = v.getUint8(o + 2);
		const across = v.getUint8(o + 3);
		o += 4;
		const nv = cards * rows * across;
		const pts = new Float32Array(nv * PER);
		for (let i = 0; i < nv; i++) {
			const q = o + i * 14;
			pts[i * PER] = v.getInt16(q, true) / 32767;
			pts[i * PER + 1] = v.getInt16(q + 2, true) / 32767;
			pts[i * PER + 2] = v.getInt16(q + 4, true) / 32767;
			pts[i * PER + 3] = v.getInt16(q + 6, true) / off;
			pts[i * PER + 4] = v.getInt16(q + 8, true) / 32767;
			pts[i * PER + 5] = v.getInt16(q + 10, true) / 32767;
			const top = v.getInt16(q + 12, true) / 16384;
			pts[i * PER + 6] = hangs ? top : Math.min(1, top);
		}
		o += nv * 14;
		lods.push({ cards, rows, across, pts });
	}
	const last = lods.at(-1);
	const far = last ? farther(last) : undefined;
	if (far) {
		lods.push(far);
	}
	return { lods, tiles };
};

// HIS HAIR A FEW PIXELS ACROSS (his head's coarsest mesh - see headGeo.ts
// HEAD_CELLS): a set of cards coarser than any groomed - half the cards
// of the coarsest, each twice as wide (as much of his head covered), and
// every other row root to tip of it (its first and last kept) - where that
// leaves no span of it far round his skull (see FAR_SPAN).
// Which half kept: as evenly over his scalp as they lie (see evenHalf) -
// not by their order in the file, which for a cut laid row by row (his
// cornrows, side by side) kept two and left two, stripes of his skin
// between (2026-12-21).
const FAR_WIDE = 2;
// (No span of a card, root to tip, further round his skull than so many
// degrees - over his skull, not hanging off it - for most of a cut's cards
// (FAR_MOST): the longer, the deeper a straight span sinks in the middle,
// to be lifted off him by as much (see lifted) - a plank standing off his
// head. The groomed coarsest go round his skull a few degrees a span (a
// short cut) to some twenty (a combed one); cornrows halved would go a
// third of the way over his head in one.)
const FAR_SPAN = 22;
const FAR_MOST = 0.95;
// (Half its cards, each twice as wide, cover as much of him as all of them
// only where they lie over each other - two deep or more where they lie
// (see deepOver): a short cut's lie eight or nine deep, a combed one's
// five or six. Cards laid side by side, one deep - his cornrows, a braid
// each and a thin part of his skin between - halved leave a part as wide
// as a braid between each two kept: stripes of his skin (2026-12-21). So
// those keep every card, far off as near.)
const FAR_DEEP = 2.5;
const farther = (L: CardsLod): CardsLod | undefined => {
	if (L.cards < 8) {
		return;
	}
	const mid = Math.floor(L.across / 2);
	const dirAt = (c: number, row: number) => (c * L.rows + row) * L.across + mid;
	// (Halved only where they lie deep enough over him - see FAR_DEEP.)
	const halve = deepOver(L) >= FAR_DEEP;
	const kept = halve
		? evenHalf(
				L,
				(c) => dirAt(c, 0),
				(c) => dirAt(c, Math.floor(L.rows / 2)),
				(c) => dirAt(c, L.rows - 1),
			)
		: [...Array(L.cards).keys()];
	const wide = halve ? FAR_WIDE : 1;
	const halved =
		L.rows <= 2
			? undefined
			: [...Array(Math.ceil(L.rows / 2)).keys()].map((k, _, a) =>
					Math.round((k * (L.rows - 1)) / (a.length - 1)),
				);
	// (Its spans over his skull, halved: how far round it the most of them
	// go.)
	let rowsOf = [...Array(L.rows).keys()];
	if (halved) {
		const spans: number[] = [];
		for (const c of kept) {
			let most = 0;
			for (let i = 1; i < halved.length; i++) {
				const a = dirAt(c, halved[i - 1]!) * PER;
				const b = dirAt(c, halved[i]!) * PER;
				if (L.pts[a + 6]! > HANGING || L.pts[b + 6]! > HANGING) {
					continue;
				}
				const d =
					L.pts[a]! * L.pts[b]! +
					L.pts[a + 1]! * L.pts[b + 1]! +
					L.pts[a + 2]! * L.pts[b + 2]!;
				most = Math.max(most, Math.acos(Math.min(1, d)));
			}
			spans.push(most);
		}
		spans.sort((x, y) => x - y);
		const at = spans[Math.floor(FAR_MOST * (spans.length - 1))] ?? 0;
		if ((at * 180) / Math.PI <= FAR_SPAN) {
			rowsOf = halved;
		}
	}
	if (!halve && rowsOf.length === L.rows) {
		return;
	}
	const rows = rowsOf.length;
	const per = rows * L.across;
	const pts = new Float32Array(kept.length * per * PER);
	let w = 0;
	for (const c of kept) {
		for (const row of rowsOf) {
			const at = (c * L.rows + row) * L.across;
			// (The middle of the row, across it.)
			let mx = 0;
			let my = 0;
			let mz = 0;
			for (let a = 0; a < L.across; a++) {
				const p = (at + a) * PER;
				mx += L.pts[p]!;
				my += L.pts[p + 1]!;
				mz += L.pts[p + 2]!;
			}
			mx /= L.across;
			my /= L.across;
			mz /= L.across;
			for (let a = 0; a < L.across; a++) {
				const p = (at + a) * PER;
				const x = mx + (L.pts[p]! - mx) * wide;
				const y = my + (L.pts[p + 1]! - my) * wide;
				const z = mz + (L.pts[p + 2]! - mz) * wide;
				const l = Math.hypot(x, y, z) || 1;
				pts[w] = x / l;
				pts[w + 1] = y / l;
				pts[w + 2] = z / l;
				for (let i = 3; i < PER; i++) {
					pts[w + i] = L.pts[p + i]!;
				}
				w += PER;
			}
		}
	}
	return { cards: kept.length, rows, across: L.across, pts };
};

// HOW DEEP A SET'S CARDS LIE OVER HIS SKULL, WHERE THEY LIE: so many ways out
// of the middle of his skull (evenly round it), each over how many of its
// cards - each card a strip root to tip down its middle, as wide as it is
// across each row (not where it hangs off his head) - on average over
// those under any.
const DEEP_WAYS = 1000;
const deepOver = (L: CardsLod): number => {
	const S = new Float32Array(DEEP_WAYS * 3);
	for (let i = 0; i < DEEP_WAYS; i++) {
		const y = 1 - (2 * (i + 0.5)) / DEEP_WAYS;
		const r = Math.sqrt(1 - y * y);
		const t = i * Math.PI * (3 - Math.sqrt(5));
		S[i * 3] = Math.cos(t) * r;
		S[i * 3 + 1] = y;
		S[i * 3 + 2] = Math.sin(t) * r;
	}
	const under = new Uint16Array(DEEP_WAYS);
	const at = (c: number, row: number, a: number) =>
		((c * L.rows + row) * L.across + a) * PER;
	// (A row's middle, and half its width.)
	const rowOf = (c: number, row: number) => {
		let x = 0;
		let y = 0;
		let z = 0;
		for (let a = 0; a < L.across; a++) {
			const o = at(c, row, a);
			x += L.pts[o]!;
			y += L.pts[o + 1]!;
			z += L.pts[o + 2]!;
		}
		const o = at(c, row, 0);
		const q = at(c, row, L.across - 1);
		return [
			x / L.across,
			y / L.across,
			z / L.across,
			Math.hypot(
				L.pts[o]! - L.pts[q]!,
				L.pts[o + 1]! - L.pts[q + 1]!,
				L.pts[o + 2]! - L.pts[q + 2]!,
			) / 2,
		] as const;
	};
	for (let c = 0; c < L.cards; c++) {
		for (let row = 0; row + 1 < L.rows; row++) {
			if (
				L.pts[at(c, row, 0) + 6]! > HANGING ||
				L.pts[at(c, row + 1, 0) + 6]! > HANGING
			) {
				continue;
			}
			const [ax, ay, az, aw] = rowOf(c, row);
			const [bx, by, bz, bw] = rowOf(c, row + 1);
			const w = Math.max(aw, bw);
			const dx = bx - ax;
			const dy = by - ay;
			const dz = bz - az;
			const dd = dx * dx + dy * dy + dz * dz || 1e-9;
			const mx = (ax + bx) / 2;
			const my = (ay + by) / 2;
			const mz = (az + bz) / 2;
			const reach = Math.sqrt(dd) / 2 + w;
			for (let s = 0; s < DEEP_WAYS; s++) {
				const x = S[s * 3]!;
				const y = S[s * 3 + 1]!;
				const z = S[s * 3 + 2]!;
				if ((x - mx) ** 2 + (y - my) ** 2 + (z - mz) ** 2 > reach * reach) {
					continue;
				}
				const t = Math.max(
					0,
					Math.min(1, ((x - ax) * dx + (y - ay) * dy + (z - az) * dz) / dd),
				);
				if (
					(x - ax - dx * t) ** 2 +
						(y - ay - dy * t) ** 2 +
						(z - az - dz * t) ** 2 <
					w * w
				) {
					under[s] = under[s]! + 1;
				}
			}
		}
	}
	let ways = 0;
	let deep = 0;
	for (const n of under) {
		if (n > 0) {
			ways += 1;
			deep += n;
		}
	}
	return ways > 0 ? deep / ways : 0;
};

// HALF OF A SET'S CARDS, AS EVENLY OVER HIS SCALP AS THEY LIE: kept in the
// order they come, each only if none already kept lies nearer than so far
// round his skull - that so far as leaves half of them (found by halving
// the way to it), each where its middle is. Cards laid as one are kept or
// left together: the two cards of a crossed lock, from the one root (see
// tools/hair/groom.py cross); a braid laid in cards end to end, each from
// where the one before it ends (his cornrows - see tools/hair/
// groom_knots.py) - every other braid kept, whole, as near the next as
// any part of it, not every other piece along each. (`root`, `middle`,
// `tip`: where in its points a card's root is, its middle, its tip.)
const evenHalf = (
	L: CardsLod,
	root: (c: number) => number,
	middle: (c: number) => number,
	tip: (c: number) => number,
): number[] => {
	const same = (a: number, b: number) =>
		L.pts[a] === L.pts[b] &&
		L.pts[a + 1] === L.pts[b + 1] &&
		L.pts[a + 2] === L.pts[b + 2];
	const groups: number[][] = [];
	// (Each group's middles, three numbers each.)
	const at: number[][] = [];
	for (let c = 0; c < L.cards; c++) {
		const m = middle(c) * PER;
		const mid = [L.pts[m]!, L.pts[m + 1]!, L.pts[m + 2]!];
		const o = root(c) * PER;
		if (c > 0 && (same(o, root(c - 1) * PER) || same(o, tip(c - 1) * PER))) {
			groups.at(-1)!.push(c);
			at.at(-1)!.push(...mid);
			continue;
		}
		groups.push([c]);
		at.push(mid);
	}
	const n = groups.length;
	const want = Math.ceil(n / 2);
	const keep = new Uint8Array(n);
	const pick = (cos: number) => {
		const xs: number[] = [];
		keep.fill(0);
		let k = 0;
		for (let g = 0; g < n; g++) {
			const ms = at[g]!;
			let near = false;
			for (let j = 0; j < ms.length && !near; j += 3) {
				const x = ms[j]!;
				const y = ms[j + 1]!;
				const z = ms[j + 2]!;
				for (let i = 0; i < xs.length; i += 3) {
					if (x * xs[i]! + y * xs[i + 1]! + z * xs[i + 2]! > cos) {
						near = true;
						break;
					}
				}
			}
			if (!near) {
				xs.push(...ms);
				keep[g] = 1;
				k += 1;
			}
		}
		return k;
	};
	// (How far apart, round his skull: the furthest that keeps half.)
	let lo = 0;
	let hi = Math.PI / 2;
	let best = 0;
	for (let i = 0; i < 14; i++) {
		const t = (lo + hi) / 2;
		if (pick(Math.cos(t)) >= want) {
			best = t;
			lo = t;
		} else {
			hi = t;
		}
	}
	pick(Math.cos(best));
	const out: number[] = [];
	for (let g = 0; g < n; g++) {
		if (keep[g]) {
			out.push(...groups[g]!);
		}
	}
	return out;
};

// The cuts groomed in cards, and the version of each one's files; and the
// picture of locks it is laid with, if one shared by several cuts (the short
// ones: its straight hair the first half of it, its coiled the second - see
// tools/hair/short_tiles.py).
// (Waves: brushed down flat in ridges round his crown - the way out of the
// middle of his skull to it, and how many ridges to the turn round it.)
export const CARD_FILES: Record<
	string,
	{
		v: number;
		atlas?: string;
		waves?: readonly [number, number, number, number];
		// (Faded round the sides: its cards on down the fade thinner and
		// shorter - see THIN. A short cut's always are.)
		fade?: boolean;
		// (A big cut - an afro, a high top: a mass of hair in layers of
		// cards - see tools/hair/groom_big.py; lit as the mass of it, so
		// much - 1 all of it, its sheen soft.)
		mass?: number;
		// (Its cards out over his skin past his hairline - a fringe pulled
		// forward over his brow, spikes splayed out over his ears: not
		// cut off at it.)
		over?: boolean;
		// Long: hanging down past his head (see faces.ts).
		hang?: boolean;
		// (His drawing's hair so thin there, or less, none of it; so thick,
		// or more, all of it - a faux hawk's sides drawn lighter than its
		// ridge are short hair all over, not hair thinned out.)
		lift?: readonly [number, number];
		// (His skin under its cards, so much, not his scalp dark with its
		// roots - between his cornrows.)
		bare?: number;
		// (A part shaved in along the side of his head: out so far to his
		// side (its sign, which side), so high, half as wide, back to -
		// faces.js units, as his skull's; his skin - see tools/hair/
		// groom_big.py parted.)
		part?: readonly [number, number, number, number];
		// (Each card as groomed, however thin his hair at its root: a loc
		// is as thick at his hairline as anywhere, and as long.)
		whole?: boolean;
		// (Long, pulled back tight - a ponytail: round his nape as a short
		// cut is.)
		tied?: boolean;
	}
> = {
	curly: { v: 1 },
	curly2: { v: 2, atlas: "curls" },
	curly3: { v: 2, atlas: "curls" },
	curlyFade1: { v: 1, atlas: "curly", fade: true },
	curlyFade2: { v: 2, atlas: "curls", fade: true },
	blowoutFade: { v: 2, atlas: "curls", fade: true },
	short: { v: 1, atlas: "short" },
	short2: { v: 1, atlas: "short" },
	short3: { v: 1, atlas: "short", waves: [0, -0.82, -0.57, 72] },
	crop: { v: 1, atlas: "short" },
	"crop-fade": { v: 1, atlas: "short" },
	"crop-fade2": { v: 1, atlas: "short" },
	"short-fade": { v: 1, atlas: "short" },
	"short-fade-2": { v: 1, atlas: "short" },
	"short-bald": { v: 1, atlas: "short" },
	// (Big coiled cuts: a mass of hair in layers of cards - tools/hair/
	// groom_big.py, coily_tiles.py.)
	afro: { v: 1, atlas: "coily", mass: 1 },
	afro2: { v: 1, atlas: "coily", mass: 1 },
	high: { v: 2, atlas: "coily", mass: 1 },
	juice: { v: 2, atlas: "coily", mass: 1, part: [-60, -96, 4, -40] },
	"tall-fade": { v: 2, atlas: "coily", mass: 1, fade: true },
	// (Spiky cuts: short hair under spikes, each a cone of hair - tools/hair/
	// groom_big.py, spike_tiles.py.)
	spike: { v: 1, atlas: "spiky", mass: 0.7 },
	spike2: { v: 1, atlas: "spiky", mass: 0.7 },
	spike3: { v: 1, atlas: "spiky", mass: 0.7, over: true },
	spike4: { v: 1, atlas: "spiky", mass: 0.7, over: true },
	"messy-short": { v: 1, atlas: "spiky", mass: 0.7, over: true },
	parted: { v: 1, atlas: "lock" },
	"middle-part": { v: 1, atlas: "lock" },
	hair: { v: 1, atlas: "lock" },
	emo: { v: 1, atlas: "lock" },
	shaggy1: { v: 1, atlas: "lock" },
	shaggy2: { v: 1, atlas: "lock" },
	messy: { v: 1, atlas: "lock" },
	shortBangs: { v: 1, atlas: "lock" },
	"faux-hawk": {
		v: 2,
		atlas: "spiky",
		mass: 0.7,
		fade: true,
		lift: [0.12, 0.36],
	},
	// (Locs and braids - tools/hair/groom_knots.py, loc_tiles.py: each loc
	// a rope of cards up to where they are tied on top of his head, out of
	// it a fountain of their ends; cornrows straight back, close together,
	// a narrow part of his skin between them - each laid out from the top
	// of his head both ways, cut at his hairline.)
	dreads: { v: 1, atlas: "knots", over: true, whole: true },
	cornrows: { v: 2, atlas: "knots", bare: 0.75, whole: true },
	"fauxhawk-fade": {
		v: 2,
		atlas: "spiky",
		mass: 0.7,
		fade: true,
		lift: [0.04, 0.5],
	},
	// (Long: hanging down - tools/hair/groom_long.py.)
	longHair: { v: 8, atlas: "lock", hang: true },
	female1: { v: 8, atlas: "lock", hang: true },
	female2: { v: 8, atlas: "lock", hang: true },
	female3: { v: 8, atlas: "lock", hang: true, tied: true },
	female4: { v: 8, atlas: "lock", hang: true },
	female5: { v: 8, atlas: "lock", hang: true },
	female6: { v: 8, atlas: "lock", hang: true },
	female7: { v: 8, atlas: "lock", hang: true },
	female9: { v: 8, atlas: "lock", hang: true },
	female10: { v: 8, atlas: "lock", hang: true },
	female12: { v: 8, atlas: "lock", hang: true },
	female11: { v: 1, atlas: "lock" },
};
export const cardsUrl = (id: string, ext: string) =>
	`/img/hair/cards/${id}.${ext}?v=${CARD_FILES[id]?.v ?? 0}`;
// (Its picture of locks: its own, or the one it shares - its name, and
// whether it holds coiled hair as well as straight.)
export const cardsAtlas = (id: string) => {
	const atlas = CARD_FILES[id]?.atlas;
	return atlas
		? { name: atlas, both: atlas === "short" }
		: { name: id, both: false };
};
// (Thinner and shorter down a fade - see THIN.)
export const cardsThin = (id: string) =>
	cardsAtlas(id).both || !!CARD_FILES[id]?.fade;
// (Hair that covers him all over: short, spiky, combed, a big cut's mass of
// it - a gap between two of its cards is no hole in it to look down. Curls,
// locs and braids are: his scalp in their shade between them.)
export const cardsSolid = (id: string) =>
	cardsAtlas(id).both || !!CARD_FILES[id]?.mass || cardsCombed(id);
// HIS SCALP UNDER HIS HAIR: so much of its color, dark to fair - his cut's
// cards (none: his hair as painted), his hair's color, 0-1 each. Dark with
// its roots, deep in the shade of it; under hair that covers him all over as
// lit as its cards (combed: as they are down between two locks).
export const scalpUnder = (
	id: string | undefined,
	[r, g, b]: readonly [number, number, number],
) => {
	const k = Math.min(
		1,
		Math.max(0, (r * 0.3 + g * 0.59 + b * 0.11 - 0.25) / 0.45),
	);
	const fair = k * k * (3 - 2 * k);
	const roots = 0.5 + 0.1 * fair;
	if (id === undefined) {
		return roots;
	}
	if (!cardsSolid(id)) {
		return roots * (0.85 + 0.45 * fair);
	}
	return cardsCombed(id) ? 0.78 : 0.94;
};
// WHERE SHORT HAIR GROWS OUT FROM: the way to his crown out of the middle of
// his skull (as tools/hair/groom.py's `whorl` has it), and how much of the
// way its strands run is out from there (see gpu/hairCards.ts uCrown).
export const CROWN = [0, -0.82, -0.572, 0.85] as const;
// (Combed: laid with the picture of combed locks - see
// tools/hair/lock_tiles.py; its ends fade out past his hairline.)
export const cardsCombed = (id: string) => CARD_FILES[id]?.atlas === "lock";
const ATLAS_V: Record<string, number> = {
	short: 1,
	coily: 1,
	spiky: 1,
	curls: 1,
	lock: 1,
	knots: 1,
};
export const atlasUrl = (name: string, level: number) =>
	`/img/hair/cards/${name}.${level}.png?v=${ATLAS_V[name] ?? CARD_FILES[name]?.v ?? 0}`;

const loading = new Map<string, Promise<CardsKit | undefined>>();
// (A cut's file no longer kept here: see gpu/heads3d.ts fineCards.)
export const forgetCards = (id: string) => {
	loading.delete(id);
};
export const loadCards = (
	id: string | undefined,
): Promise<CardsKit | undefined> => {
	if (!id || !CARD_FILES[id]) {
		return Promise.resolve(undefined);
	}
	let got = loading.get(id);
	if (!got) {
		const mine = (async () => {
			try {
				const r = await fetch(cardsUrl(id, "bin"));
				return r.ok
					? parseCards(await r.arrayBuffer(), !!CARD_FILES[id]?.hang)
					: undefined;
			} catch {
				return undefined;
			}
		})();
		got = mine;
		loading.set(id, mine);
		void mine.then((kit) => {
			if (!kit && loading.get(id) === mine) {
				loading.delete(id);
			}
		});
	}
	return got;
};

// HIS SCALP ANY WAY OUT FROM THE MIDDLE OF HIS SKULL (between its points -
// see hairMass.ts scalpOf): how far out his skull is, how much hair grows
// there.
export const scalpAt = (
	s: Pick<Scalp, "N" | "grid" | "rs" | "dens">,
	dx: number,
	dy: number,
	dz: number,
): [number, number] => {
	// (The cube's face it comes out through - see hairMass.ts FACES - and
	// where across it and down it.)
	let best = 0;
	let most = dx;
	let u = -dz;
	let v = dy;
	if (-dx > most) {
		best = 1;
		most = -dx;
		u = dz;
	}
	if (-dy > most) {
		best = 2;
		most = -dy;
		u = dx;
		v = dz;
	}
	if (dy > most) {
		best = 3;
		most = dy;
		u = dx;
		v = -dz;
	}
	if (dz > most) {
		best = 4;
		most = dz;
		u = dx;
		v = dy;
	}
	if (-dz > most) {
		best = 5;
		most = -dz;
		u = -dx;
		v = dy;
	}
	const N = s.N;
	const fi = ((Math.atan(u / most) / (Math.PI / 4) + 1) / 2) * N;
	const fj = ((Math.atan(v / most) / (Math.PI / 4) + 1) / 2) * N;
	const i0 = Math.max(0, Math.min(N - 1, Math.floor(fi)));
	const j0 = Math.max(0, Math.min(N - 1, Math.floor(fj)));
	const tx = Math.max(0, Math.min(1, fi - i0));
	const ty = Math.max(0, Math.min(1, fj - j0));
	const G = s.grid[best]!;
	const k = j0 * (N + 1) + i0;
	const p00 = G[k]!;
	const p10 = G[k + 1]!;
	const p01 = G[k + N + 1]!;
	const p11 = G[k + N + 2]!;
	const { rs, dens } = s;
	return [
		(rs[p00]! * (1 - tx) + rs[p10]! * tx) * (1 - ty) +
			(rs[p01]! * (1 - tx) + rs[p11]! * tx) * ty,
		(dens[p00]! * (1 - tx) + dens[p10]! * tx) * (1 - ty) +
			(dens[p01]! * (1 - tx) + dens[p11]! * tx) * ty,
	];
};

// A POINT OF HIS HAIR'S CARDS (bytes each - half what sixteen numbers in
// full would take: some 3 MB a man with cards, kept on a phone's card all
// game, counts against what its page may have - see heads3d.ts
// letGoOfPage): where it is (three numbers in full); the way along the
// card root to tip, across it, and out of him there (each three numbers
// of ten bits in four bytes - a tenth of a degree); where on the picture
// of its locks, how far root to tip (halved), how much hair grows at its
// root (halved: his hairline) - four numbers of sixteen bits, as fine as
// its file has them.
export const CARD_POINT = 32;
const CARD_WORDS = CARD_POINT / 4;
const ten = (v: number) =>
	Math.round(Math.max(-1, Math.min(1, v)) * 511) & 0x3ff;
const way = (x: number, y: number, z: number) =>
	(ten(x) | (ten(y) << 10) | (ten(z) << 20)) >>> 0;
const sixteen = (v: number) => Math.round(Math.max(-1, Math.min(1, v)) * 32767);
// (A point read back, as the card has it: where it is, how much grows at
// its root - for tests and tools.)
export const cardPointAt = (points: Uint8Array, i: number) => {
	const f = new Float32Array(
		points.buffer,
		points.byteOffset + i * CARD_POINT,
		3,
	);
	const s = new Int16Array(
		points.buffer,
		points.byteOffset + i * CARD_POINT + 24,
		4,
	);
	return {
		x: f[0]!,
		y: f[1]!,
		z: f[2]!,
		u: s[0]! / 32767,
		v: s[1]! / 32767,
		out: (s[2]! / 32767) * 2,
		dens: (s[3]! / 32767) * 2,
	};
};
export const cardPoints = (points: Uint8Array) =>
	points.byteLength / CARD_POINT;
export type HairCards = {
	id: string;
	// The finest first (as his head's meshes): its points (CARD_POINT bytes
	// each), its triangles.
	lods: { points: Uint8Array; idx: Uint16Array }[];
	reach: number;
	// His ear, as his cut goes round it (see hairGrown.ts SIDE).
	ear: GrownEar;
	// What they were laid from: the finest laid again from it when wanted,
	// not kept all game (see gpu/heads3d.ts).
	src?: { scalp: ScalpCards; flip: boolean };
};
// (A card whose root has less hair than so much is left off - his
// hairline his own; till so much, it is smaller.)
export const ROOT = [0.3, 0.75] as const;
// (Its rows no further out over his scalp than where so much grows.)
export const EDGE = 0.45;
// (A combed cut's cards go on past where it grows, and fade out there as
// it thins - see gpu/hairCards.ts - its ends over his hairline soft, not
// cut off row by row.)
// (A short cut's cards go on down a fade, thinner and shorter as it thins
// out - see gpu/hairCards.ts - to where so little grows; as long as they
// are where so much grows, and so much of that at the least.)
export const THIN = {
	root: 0.14,
	edge: 0.1,
	full: [0.1, 0.8],
	least: 0.25,
} as const;

// EACH SPAN OF A CARD AS FAR OFF HIS SKULL AS ITS ENDS: a card is laid
// point by point round his skull, each point so far off it, and the card
// between them straight - a span between two points further round his
// skull than a few degrees sinks in the middle, under the height of its
// ends (as far as a chord from an arc: so much shorter than their way out
// of the middle of his skull - half the angle between them, its cosine),
// and wider apart than its height off him, into his head: his scalp
// through his hair where its cards are fewer and wider, the further off
// he is (seen as stripes of skin through cornrows, patches through short
// hair - 2026-12-21). So each point is lifted, out from the middle of his
// skull, as far as the most any span from it sinks - across the card, root
// to tip, and corner to corner of each of its squares (as it is cut into
// triangles) - each span's middle then as far off him as its ends. As fine
// as the groomed cards are laid close, it is next to nothing; the coarser,
// all it takes. (Not hair hanging down off his head: nothing of him under
// it.)
const lifted = (
	pos: Float32Array,
	rows: number,
	across: number,
	C: readonly number[],
	// (Each point's: 1 hanging off his head.)
	hang: Uint8Array,
	// (Room for each point's: as many as `pos` has points.)
	out: Float32Array,
	up: Float32Array,
) => {
	const n = rows * across;
	const cx = C[0]!;
	const cy = C[1]!;
	const cz = C[2]!;
	for (let k = 0; k < n; k++) {
		const x = pos[k * 3]! - cx;
		const y = pos[k * 3 + 1]! - cy;
		const z = pos[k * 3 + 2]! - cz;
		out[k] = Math.sqrt(x * x + y * y + z * z);
		up[k] = 0;
	}
	const sink = (a: number, b: number) => {
		if (hang[a] || hang[b]) {
			return;
		}
		const x = pos[a * 3]! + pos[b * 3]! - 2 * cx;
		const y = pos[a * 3 + 1]! + pos[b * 3 + 1]! - 2 * cy;
		const z = pos[a * 3 + 2]! + pos[b * 3 + 2]! - 2 * cz;
		const s = (out[a]! + out[b]! - Math.sqrt(x * x + y * y + z * z)) / 2;
		if (s > up[a]!) {
			up[a] = s;
		}
		if (s > up[b]!) {
			up[b] = s;
		}
	};
	for (let row = 0; row < rows; row++) {
		for (let col = 0; col < across; col++) {
			const k = row * across + col;
			if (col + 1 < across) {
				sink(k, k + 1);
			}
			if (row + 1 < rows) {
				sink(k, k + across);
				if (col + 1 < across) {
					sink(k, k + across + 1);
				}
			}
		}
	}
	for (let k = 0; k < n; k++) {
		const s = up[k]!;
		// (Less than a hundredth of his skull's unit: nothing to see.)
		if (s <= 0.01) {
			continue;
		}
		const f = 1 + s / (out[k]! || 1);
		pos[k * 3] = cx + (pos[k * 3]! - cx) * f;
		pos[k * 3 + 1] = cy + (pos[k * 3 + 1]! - cy) * f;
		pos[k * 3 + 2] = cz + (pos[k * 3 + 2]! - cz) * f;
	}
};

const sm = (a: number, b: number, x: number) => {
	const t = Math.max(0, Math.min(1, (x - a) / (b - a)));
	return t * t * (3 - 2 * t);
};

// HIS HAIR'S CARDS ON HIS SKULL: each laid as far off his skull as on the
// skull it was groomed on, the way out from the middle of his skull it
// was; mirrored if his hair is drawn mirrored.
// HIS HAIR AS FULL AS HE IS DRAWN: a cut is groomed once, on one head, and
// stood off every man's as far as off that one - a high top half again as
// tall as drawn, curls flat to the sides of him where the drawing has them
// out over his ears. So each way up from the middle of his skull, seen from in
// front, its cards stand off him so many times as far as they were groomed to:
// as far as the drawing's own outline does (`by`: every so many degrees, to
// either side of straight up, up to `most` of them). A cut drawn flat to his
// skull is still hair, so far off it; no more than so many times taller or
// shorter - spikes hardly shorter, too thin for his outline to say how long;
// its outline a lock wide, not each of its spikes. Straight ahead of
// him and behind him, where no outline says, as it is on the whole.
const FULL = {
	by: 10,
	most: 120,
	flat: 9,
	least: 0.55,
	spikes: 0.88,
	times: 1.7,
	way: [0.25, 0.8],
	grows: 0.3,
	from: 60,
	to: 330,
} as const;
const FULLS = (2 * FULL.most) / FULL.by + 1;
const mostBy = (of: ArrayLike<number>, i: number) =>
	Math.max(of[Math.max(0, i - 1)]!, of[i]!, of[Math.min(FULLS - 1, i + 1)]!);
// (What of his outline as drawn it goes by: his hair's, his head's.)
type Drawn = Pick<Scalp, "C" | "silAt" | "headAt">;
const outlineAt = ({ C }: Drawn, at: Drawn["silAt"]) => {
	const out = new Float32Array(FULLS);
	for (let i = 0; i < FULLS; i++) {
		const a = ((i * FULL.by - FULL.most) * Math.PI) / 180;
		const sx = Math.sin(a);
		const sy = -Math.cos(a);
		for (let t = FULL.from; t < FULL.to; t += 2) {
			if (at(C[0] + sx * t, C[1] + sy * t) > 0) {
				out[i] = t;
			}
		}
	}
	return out;
};
// (How far off his skull it was groomed to, each way: 0, none of it - or a
// cut that stays as groomed, undefined.)
export const fullGroomed = (
	scalp: Scalp,
	L: CardsLod,
	id: string,
	flip: boolean,
): Float32Array | undefined => {
	const file = CARD_FILES[id];
	if (!file || file.hang || file.whole) {
		return;
	}
	const groomed = new Float32Array(FULLS);
	for (let o = 0; o < L.pts.length; o += PER) {
		const dx = L.pts[o]! * (flip ? -1 : 1);
		const dy = L.pts[o + 1]!;
		const [r, d] = scalpAt(scalp, dx, dy, L.pts[o + 2]!);
		const at = Math.round(
			((Math.atan2(dx, -dy) * 180) / Math.PI + FULL.most) / FULL.by,
		);
		if (d >= FULL.grows && at >= 0 && at < FULLS) {
			groomed[at] = Math.max(
				groomed[at]!,
				(r + L.pts[o + 3]!) * Math.hypot(dx, dy),
			);
		}
	}
	const skull = outlineAt(scalp, scalp.headAt);
	return groomed.map((g, i) =>
		g > 0 ? Math.max(0, mostBy(groomed, i) - mostBy(skull, i)) : 0,
	);
};
// (So how many times as far, each way; and last, on the whole.)
export const fullOf = (
	scalp: Drawn,
	groomed: ArrayLike<number>,
	id: string,
): Float32Array => {
	const drawn = outlineAt(scalp, scalp.silAt);
	const skull = outlineAt(scalp, scalp.headAt);
	const least = CARD_FILES[id]?.atlas === "spiky" ? FULL.spikes : FULL.least;
	const raw = new Float32Array(FULLS).fill(1);
	for (let i = 0; i < FULLS; i++) {
		const off = groomed[i]!;
		if (off > 1) {
			const want = Math.max(
				mostBy(drawn, i) - mostBy(skull, i),
				Math.min(off, FULL.flat),
			);
			raw[i] = Math.max(least, Math.min(FULL.times, want / off));
		}
	}
	const full = new Float32Array(FULLS + 1);
	for (let i = 0; i < FULLS; i++) {
		full[i] =
			(raw[Math.max(0, i - 1)]! +
				2 * raw[i]! +
				raw[Math.min(FULLS - 1, i + 1)]!) /
			4;
		// (On the whole: over the top of him.)
		if (Math.abs(i * FULL.by - FULL.most) <= 60) {
			full[FULLS]! += full[i]! / (120 / FULL.by + 1);
		}
	}
	return full;
};
export const fullAt = (full: Float32Array, dx: number, dy: number) => {
	const at = Math.max(
		0,
		Math.min(
			FULLS - 1.001,
			((Math.atan2(dx, -dy) * 180) / Math.PI + FULL.most) / FULL.by,
		),
	);
	const i = Math.floor(at);
	const k = full[i]! + (full[i + 1]! - full[i]!) * (at - i);
	return (
		full[FULLS]! +
		(k - full[FULLS]!) * sm(FULL.way[0], FULL.way[1], Math.hypot(dx, dy))
	);
};
export const cardsBuild = (
	scalp: Scalp,
	kit: CardsKit,
	id: string,
	flip: boolean,
	under?: readonly Strap[],
): HairCards => {
	let reach = 0;
	const groomed = fullGroomed(scalp, kit.lods[1] ?? kit.lods[0]!, id, flip);
	const full = groomed && fullOf(scalp, groomed, id);
	const { C, N, grid, rs, dens, ear } = scalp;
	const from: ScalpCards = {
		C,
		N,
		grid,
		rs,
		dens,
		ear,
		...(under && under.length > 0 && { under }),
		...(full && { full }),
	};
	const lods = kit.lods.map((L) => {
		const l = cardsLod(from, L, id, flip);
		reach = Math.max(reach, l.reach);
		return { points: l.points, idx: l.idx };
	});
	return { id, lods, reach, ear, src: { scalp: from, flip } };
};
// What of his skull his cards are laid from (see cardsBuild): kept, so the
// finest of them can be laid again when wanted (see gpu/heads3d.ts).
export type ScalpCards = Pick<
	Scalp,
	"C" | "N" | "grid" | "rs" | "dens" | "ear"
> & {
	// (How many times as far off him as groomed, each way: see FULL.)
	full?: Float32Array;
	// What is strapped round his head, his hair pressed down under it (see
	// headWear.ts).
	under?: readonly Strap[];
};
const mixTo = (a: number, b: number, t: number) => a + (b - a) * t;
const joined = <T extends Uint8Array | Uint16Array>(
	out: T,
	parts: readonly T[],
) => {
	let n = 0;
	for (const part of parts) {
		out.set(part, n);
		n += part.length;
	}
	return out;
};
// THE BODY OF COMBED HAIR, UNDER ITS LOCKS: they lie on hair, not on air. A
// cut combed up off his head is a shell of cards, his scalp a finger's width
// under it: looked in at between two of them - at his crown, where they all
// lie away from each other, down his part - there was a dark hole in his
// hair, or, over the top of his head, the wall behind him. So under them one
// sheet of the same hair, all round him out from his crown (so many round
// him, so many down him, each so many degrees), so much of the way as high
// off his scalp as the cards there are - down in his part where they are
// low - and into his scalp toward his hairline, where his hair thins out.
// (Only close: where it is no more than so much of all that is drawn of his
// hair. Further off there is no looking in between them.)
const BODY = {
	share: 0.3,
	round: 16,
	down: 11,
	step: 10.5,
	high: [1, 0.5],
	sinks: 4,
	from: [0.7, 1],
} as const;
// (How much more the higher of the cards over a point of it count.)
const HIGHEST = 8;
const bodyOfHair = (
	{ C }: Pick<ScalpCards, "C">,
	cards: Uint8Array,
	at: (dx: number, dy: number, dz: number) => [number, number],
) => {
	const { round, down, step } = BODY;
	const F = new Float32Array(
		cards.buffer,
		cards.byteOffset,
		cards.byteLength / 4,
	);
	// (Out from his crown, and two ways across from it.)
	const [, ay, az] = CROWN;
	const al = Math.hypot(ay, az);
	const A = [0, ay / al, az / al] as const;
	const B = [0, -A[2], A[1]] as const;
	// How high the cards lie off him, all round (each point's to the four
	// of the sheet's round it).
	const sum = new Float32Array(round * down);
	const wt = new Float32Array(round * down);
	for (let w = 0; w < F.length; w += CARD_WORDS) {
		const x = F[w]! - C[0];
		const y = F[w + 1]! - C[1];
		const z = F[w + 2]! - C[2];
		const r = Math.hypot(x, y, z) || 1;
		const h = Math.max(0, r - at(x / r, y / r, z / r)[0]);
		const a = (y * A[1] + z * A[2]) / r;
		const b = (y * B[1] + z * B[2]) / r;
		const i = (Math.acos(Math.max(-1, Math.min(1, a))) * 180) / Math.PI / step;
		const j = ((Math.atan2(x / r, b) / (2 * Math.PI) + 1) % 1) * round;
		const i0 = Math.floor(i);
		const j0 = Math.floor(j);
		for (const [ii, wi] of [
			[i0, 1 - (i - i0)],
			[i0 + 1, i - i0],
		] as const) {
			if (ii >= down) {
				continue;
			}
			for (const [jj, wj] of [
				[j0, 1 - (j - j0)],
				[j0 + 1, j - j0],
			] as const) {
				const k = ii * round + (jj % round);
				// (The highest of them the most.)
				sum[k]! += h ** HIGHEST * wi * wj;
				wt[k]! += wi * wj;
			}
		}
	}
	// (Each as those round it too; at his crown, all of them one.)
	const high = (i: number, j: number) => {
		let s = 0;
		let n = 0;
		for (let di = -1; di <= 1; di++) {
			for (let dj = -1; dj <= 1; dj++) {
				const ii = i + di;
				if (ii >= 0 && ii < down) {
					const all = ii === 0 || i === 0;
					for (let q = 0; q < (all ? round : 1); q++) {
						const k = ii * round + ((j + dj + q + round) % round);
						s += sum[k]!;
						n += wt[k]!;
					}
				}
			}
		}
		return n > 0 ? (s / n) ** (1 / HIGHEST) : 0;
	};
	// (A strip down from his crown for each way round him, a lock's picture
	// across it.)
	const points = new ArrayBuffer(round * 2 * down * CARD_POINT);
	const P32 = new Float32Array(points);
	const U32 = new Uint32Array(points);
	const I16 = new Int16Array(points);
	const idx: number[] = [];
	let n = 0;
	for (let j = 0; j < round; j++) {
		for (let i = 0; i < down; i++) {
			const t = (i * step * Math.PI) / 180;
			for (let e = 0; e < 2; e++) {
				const f = ((j + e) / round) * 2 * Math.PI;
				const s = Math.sin(t);
				const c = Math.cos(t);
				const sf = Math.sin(f);
				const cf = Math.cos(f);
				const dx = s * sf;
				const dy = c * A[1] + s * cf * B[1];
				const dz = c * A[2] + s * cf * B[2];
				const [r, d] = at(dx, dy, dz);
				const grows = sm(BODY.from[0], BODY.from[1], d);
				const out =
					r +
					high(i, (j + e) % round) *
						mixTo(BODY.high[0], BODY.high[1], sm(35, 80, i * step)) *
						grows -
					BODY.sinks * (1 - grows);
				const w = n * CARD_WORDS;
				P32[w] = C[0] + dx * out;
				P32[w + 1] = C[1] + dy * out;
				P32[w + 2] = C[2] + dz * out;
				U32[w + 3] = way(
					c * sf,
					-s * A[1] + c * cf * B[1],
					-s * A[2] + c * cf * B[2],
				);
				U32[w + 4] = way(cf, -sf * B[1], -sf * B[2]);
				U32[w + 5] = way(dx, dy, dz);
				const h = w * 2 + 12;
				I16[h] = sixteen(((j % 8) + 0.2 + 0.6 * e) / 8);
				I16[h + 1] = sixteen(0.6 - (0.4 * i) / (down - 1));
				I16[h + 2] = sixteen(0.5 / 2);
				I16[h + 3] = sixteen(d / 2);
				n += 1;
			}
			if (i > 0) {
				idx.push(n - 4, n - 3, n - 1, n - 4, n - 1, n - 2);
			}
		}
	}
	return { points: new Uint8Array(points), idx: Uint16Array.from(idx) };
};
// One of his cards' meshes, off one of its kit's (see cardsBuild).
export const cardsLod = (
	scalp: ScalpCards,
	L: CardsLod,
	id: string,
	flip: boolean,
): { points: Uint8Array; idx: Uint16Array; reach: number } => {
	const { C, under } = scalp;
	const thin = cardsThin(id);
	const over = !!CARD_FILES[id]?.over;
	const combed = cardsCombed(id);
	const lift = CARD_FILES[id]?.lift;
	const whole = !!CARD_FILES[id]?.whole;
	const at = (dx: number, dy: number, dz: number): [number, number] => {
		const [r, d] = scalpAt(scalp, dx, dy, dz);
		return [r, lift ? sm(lift[0], lift[1], d) : d];
	};
	// (A cut laid whole goes as far as it was groomed to - its rows on to
	// the edge of his hairline, where its last hairs are.)
	const rootLeast = thin || whole ? THIN.root : ROOT[0];
	const edge = thin || whole ? THIN.edge : combed ? -1 : EDGE;
	let reach = 0;
	{
		const per = L.rows * L.across;
		// (Room for every card's points, cut to those laid.)
		const bytes = new ArrayBuffer(L.cards * per * CARD_POINT);
		const F32 = new Float32Array(bytes);
		const U32 = new Uint32Array(bytes);
		const I16 = new Int16Array(bytes);
		let nPts = 0;
		const idx = new Uint16Array(L.cards * (L.rows - 1) * (L.across - 1) * 6);
		let nIdx = 0;
		const pos = new Float32Array(per * 3);
		const hang = new Uint8Array(per);
		const outOf = new Float32Array(per);
		const up = new Float32Array(per);
		for (let c = 0; c < L.cards; c++) {
			const base = c * per;
			// (Its root: the middle of its first row.)
			const ro = (base + Math.floor(L.across / 2)) * PER;
			const fx = flip ? -1 : 1;
			const [, rootD] = at(L.pts[ro]! * fx, L.pts[ro + 1]!, L.pts[ro + 2]!);
			if (rootD < rootLeast) {
				continue;
			}
			const less = whole ? 1 : sm(ROOT[0], ROOT[1], rootD);
			const mid = new Float32Array(L.rows * 3);
			const dens = new Float32Array(per);
			// (No further than his hair grows: a row out over his skin where
			// none grows is where the one before it was - his hairline cut
			// clean, as a barber lines it up.)
			let rows = L.rows;
			for (let row = 1; row < L.rows && !over; row++) {
				const m = (base + row * L.across + Math.floor(L.across / 2)) * PER;
				const [, d] = at(L.pts[m]! * fx, L.pts[m + 1]!, L.pts[m + 2]!);
				if (d < edge) {
					rows = row;
					break;
				}
			}
			if (rows < 2) {
				continue;
			}
			for (let k = 0; k < per; k++) {
				const row = Math.min(rows - 1, Math.floor(k / L.across));
				const o = (base + row * L.across + (k % L.across)) * PER;
				const dx = L.pts[o]! * fx;
				const dy = L.pts[o + 1]!;
				const dz = L.pts[o + 2]!;
				const [r, d] = at(dx, dy, dz);
				dens[k] = d;
				// (Long hair hanging off his head: as far out as it hangs, not
				// thinner at his hairline.)
				const h =
					L.pts[o + 3]! *
					(scalp.full ? fullAt(scalp.full, dx, dy) : 1) *
					(L.pts[o + 6]! > HANGING
						? 1
						: thin
							? THIN.least +
								(1 - THIN.least) * sm(THIN.full[0], THIN.full[1], d)
							: 0.55 + 0.45 * less);
				let out = r + h;
				if (under) {
					// (Where it comes to rest is not straight under where it was:
					// level with the strap as it lies there.)
					for (let go = 0; go < 2; go++) {
						out =
							r +
							Math.min(
								h,
								hairUnder(
									under,
									C[0] + dx * out,
									C[1] + dy * out,
									C[2] + dz * out,
								),
							);
					}
				}
				pos[k * 3] = C[0] + dx * out;
				pos[k * 3 + 1] = C[1] + dy * out;
				pos[k * 3 + 2] = C[2] + dz * out;
			}
			// (Narrower at his hairline: toward its middle.)
			for (let row = 0; row < L.rows; row++) {
				const m = row * L.across + Math.floor(L.across / 2);
				mid[row * 3] = pos[m * 3]!;
				mid[row * 3 + 1] = pos[m * 3 + 1]!;
				mid[row * 3 + 2] = pos[m * 3 + 2]!;
			}
			if (less < 1) {
				for (let k = 0; k < per; k++) {
					const row = Math.floor(k / L.across);
					for (let i = 0; i < 3; i++) {
						pos[k * 3 + i] =
							mid[row * 3 + i]! +
							(pos[k * 3 + i]! - mid[row * 3 + i]!) * (0.5 + 0.5 * less);
					}
				}
			}
			// (No span of it under his skull: see lifted.)
			for (let k = 0; k < rows * L.across; k++) {
				hang[k] = L.pts[(base + k) * PER + 6]! > HANGING ? 1 : 0;
			}
			lifted(pos, rows, L.across, C, hang, outOf, up);
			const first = nPts;
			const v0 = L.pts[base * PER + 5]!;
			const vN = L.pts[(base + per - 1) * PER + 5]!;
			for (let k = 0; k < rows * L.across; k++) {
				const row = Math.floor(k / L.across);
				const col = k % L.across;
				const o = (base + k) * PER;
				const p = k * 3;
				// (Along: from the row before to the row after; across: from
				// the point before to the point after - his mirror turns it.)
				const ra = Math.max(0, row - 1);
				const rb = Math.min(rows - 1, row + 1);
				const ca = Math.max(0, col - 1);
				const cb = Math.min(L.across - 1, col + 1);
				const A = (ra * L.across + col) * 3;
				const B = (rb * L.across + col) * 3;
				const P = (row * L.across + ca) * 3;
				const Q = (row * L.across + cb) * 3;
				let ax = pos[B]! - pos[A]!;
				let ay = pos[B + 1]! - pos[A + 1]!;
				let az = pos[B + 2]! - pos[A + 2]!;
				let al = Math.hypot(ax, ay, az) || 1;
				ax /= al;
				ay /= al;
				az /= al;
				let bx = (pos[Q]! - pos[P]!) * fx;
				let by = (pos[Q + 1]! - pos[P + 1]!) * fx;
				let bz = (pos[Q + 2]! - pos[P + 2]!) * fx;
				al = Math.hypot(bx, by, bz) || 1;
				bx /= al;
				by /= al;
				bz /= al;
				const x = pos[p]!;
				const y = pos[p + 1]!;
				const z = pos[p + 2]!;
				const ox = x - C[0];
				const oy = y - C[1];
				const oz = z - C[2];
				reach = Math.max(reach, Math.hypot(x, y, z));
				const w = nPts * CARD_WORDS;
				F32[w] = x;
				F32[w + 1] = y;
				F32[w + 2] = z;
				U32[w + 3] = way(ax, ay, az);
				U32[w + 4] = way(bx, by, bz);
				// (Hanging below the middle of his head: out of him level, as
				// hair hanging down his back faces - not toward his feet.)
				// (And as its card lies there, half: the waves of it catching
				// the light.)
				const hang = L.pts[o + 6]! > HANGING;
				const hy = hang && oy > 0 ? 0.3 : 1;
				const hl = Math.hypot(ox, oy * hy, oz) || 1;
				let ux = ox / hl;
				let uy = (oy * hy) / hl;
				let uz = oz / hl;
				if (hang) {
					let nx = ay * bz - az * by;
					let ny = az * bx - ax * bz;
					let nz = ax * by - ay * bx;
					const s = Math.sign(nx * ux + ny * uy + nz * uz) || 1;
					nx = ux + nx * s;
					ny = uy + ny * s;
					nz = uz + nz * s;
					const nl = Math.hypot(nx, ny, nz) || 1;
					ux = nx / nl;
					uy = ny / nl;
					uz = nz / nl;
				}
				U32[w + 5] = way(ux, uy, uz);
				const h = w * 2 + 12;
				I16[h] = sixteen(L.pts[o + 4]!);
				// (Shortened at his hairline: the whole of its picture, root
				// to tip, over what is left of it - a braid's cut off, its
				// picture as it was.)
				I16[h + 1] = sixteen(
					rows === L.rows || whole
						? L.pts[o + 5]!
						: v0 + ((vN - v0) * row) / (rows - 1),
				);
				I16[h + 2] = sixteen(L.pts[o + 6]! / 2);
				// (A combed cut's points fade out where his hair does not grow
				// - but not its long hair hanging down, off his head.)
				I16[h + 3] = sixteen(
					(thin || combed
						? combed && L.pts[o + 6]! > HANGING
							? 1
							: dens[k]!
						: rootD) / 2,
				);
				nPts += 1;
			}
			for (let row = 0; row < rows - 1; row++) {
				for (let col = 0; col < L.across - 1; col++) {
					const a = first + row * L.across + col;
					const b = a + 1;
					const d = a + L.across;
					const e = d + 1;
					idx[nIdx++] = a;
					idx[nIdx++] = b;
					idx[nIdx++] = e;
					idx[nIdx++] = a;
					idx[nIdx++] = e;
					idx[nIdx++] = d;
				}
			}
		}
		const points = new Uint8Array(bytes, 0, nPts * CARD_POINT);
		const faces = idx.subarray(0, nIdx);
		const body =
			combed && BODY.round * (BODY.down - 1) * 6 <= BODY.share * nIdx
				? bodyOfHair(scalp, points, at)
				: undefined;
		if (!body || nPts + cardPoints(body.points) > 0xffff) {
			return { points: points.slice(), idx: faces.slice(), reach };
		}
		return {
			points: joined(new Uint8Array(points.length + body.points.length), [
				points,
				body.points,
			]),
			idx: joined(new Uint16Array(nIdx + body.idx.length), [
				faces,
				body.idx.map((i) => i + nPts),
			]),
			reach,
		};
	}
};
