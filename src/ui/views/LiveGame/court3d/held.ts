import { coarseHere } from "./here.ts";
import { PHONE_PAGE_MB, type PageHolder } from "./phoneBudget.ts";

// WHAT THE 3D HOLDS, COUNTED - for the log (see runLog.ts), so a phone's
// log says what its tab is made of. Safari gives a tab one allowance for
// everything in it: the page, every worker, the pictures on the card; past
// about half of it every clean-up of the page's memory stops the whole
// page, and past all of it iOS reloads the page - and Safari tells a page
// nothing of how much it holds. So the 3D counts what it can of its own,
// each holder apart, against its share of a phone's budget ("3D on
// iPhones: the big picture", 2026-12-16; held to it in WebKit by
// tools/court3d-memory/budget.ts):
// - the card: its pictures and points (see gpu/glCount.ts, with the meter
//   on), and each drawing's buffers (its canvas's size);
// - 2D canvases (each one's pixels, as big as it is now - one let go of is
//   0 by 0: see letGo.ts) and pictures loaded to paint from;
// - the staged game: as its builder sized it when it sent each part (see
//   stager.ts serveStaging, sizeOf below);
// - heads: his close-up parts kept off the card meanwhile (see
//   gpu/heads3d.ts), heads with depth waiting for the card (see faces.ts);
// - sound: the sounds held ready to play;
// - data: what the game is staged and drawn from, loaded once (the moves,
//   the learned engine's weights);
// - each worker: how many there are (each a JavaScript engine of its own,
//   its own copy of its code) and what each says it holds of its own (see
//   workerReport) - its heap beside it, which no page can read, only the
//   budget test (see budget.ts).
//
// Nothing here is held by what counts it: each thing by a WeakRef, gone
// from the count once it is collected.

export type HeldKind =
	| "canvases"
	| "pictures"
	| "staged"
	| "heads"
	| "sound"
	| "data"
	| "buffers";

type Entry = {
	kind: HeldKind;
	ref: WeakRef<object>;
	bytes: number;
};
// As big as it is when counted - a canvas, made bigger or let go of. Kept
// with the thing itself, not in the count: how to size something can hold
// on to it (a function made where the thing was made keeps what is there),
// and then the count would keep it for good - as it did every game's
// sounds, 24 MB more a game on a phone (12-21).
const sizes = new WeakMap<object, (it: object) => number>();
const entries: Entry[] = [];
const keyed = new WeakMap<object, Entry>();
const counted = new WeakSet<object>();

// `it` held, `bytes` of it (or as `size` says when counted) - under `key`,
// in place of whatever was counted under that key before (the staged game
// so far, a part put on the end of it). Once only for the same thing.
export const holdSize = (
	kind: HeldKind,
	it: object,
	bytes: number | ((it: object) => number),
	key?: object,
) => {
	if (typeof WeakRef === "undefined") {
		return;
	}
	const n = typeof bytes === "number" ? bytes : 0;
	const sized = () => {
		if (typeof bytes === "function") {
			sizes.set(it, bytes);
		} else {
			sizes.delete(it);
		}
	};
	if (key) {
		const had = keyed.get(key);
		if (had) {
			sized();
			had.ref = new WeakRef(it);
			had.bytes = n;
			had.kind = kind;
			return;
		}
	} else if (counted.has(it)) {
		return;
	}
	sized();
	const e: Entry = { kind, ref: new WeakRef(it), bytes: n };
	entries.push(e);
	if (key) {
		keyed.set(key, e);
	} else {
		counted.add(it);
	}
};
// (Counted no longer, under that key.)
export const letGoHeld = (key: object) => {
	const e = keyed.get(key);
	if (e) {
		keyed.delete(key);
		e.bytes = 0;
		e.ref = new WeakRef(NOTHING);
	}
};
const NOTHING = {};

// A 2D canvas's pixels, as big as it is now.
export const canvasBytes = (c: object) => {
	const x = c as { width?: number; height?: number };
	return (x.width ?? 0) * (x.height ?? 0) * 4;
};
// A picture's, decoded - an ImageBitmap closed has none.
export const pictureBytes = (p: object) => {
	const x = p as {
		naturalWidth?: number;
		naturalHeight?: number;
		width?: number;
		height?: number;
	};
	return (
		(x.naturalWidth ?? x.width ?? 0) * (x.naturalHeight ?? x.height ?? 0) * 4
	);
};

// Each kind now, and how many of each (bytes).
export type HeldNow = Record<HeldKind, { bytes: number; n: number }>;
export const heldNow = (): HeldNow => {
	const out = {} as HeldNow;
	let w = 0;
	for (const e of entries) {
		const it = e.ref.deref();
		if (!it || it === NOTHING) {
			continue;
		}
		entries[w++] = e;
		const b = sizes.get(it)?.(it) ?? e.bytes;
		const o = (out[e.kind] ??= { bytes: 0, n: 0 });
		o.bytes += b;
		o.n += b > 0 ? 1 : 0;
	}
	entries.length = w;
	return out;
};

// ROOM IN ITS SHARE OF THE BUDGET (see phoneBudget.ts) for `bytes` more of
// a kind - on a phone; a computer has no shares. What makes something of
// a kind that can do without (a head with depth, past the men that matter
// most) asks first.
export const roomFor = (kind: PageHolder & HeldKind, bytes: number): boolean =>
	!coarseHere() ||
	(heldNow()[kind]?.bytes ?? 0) + bytes <= PHONE_PAGE_MB[kind] * 2 ** 20;

// HOW MUCH SOMETHING TAKES IN MEMORY, near enough: each object, list and
// string in it once, as JavaScriptCore keeps them on a 64-bit phone (a
// cell's head, 8 bytes a slot, a list's 8 bytes an item, a string's
// characters), each typed array's buffer once - not an engine's exact
// count, but what it grows and shrinks by. Only data: what can be sent
// between threads (a staged game as its builder sends it).
const CELL = 16;
const roundCell = (b: number) => Math.ceil(b / 16) * 16;
export const sizeOf = (value: unknown): number => {
	const seen = new Set<object>();
	const strings = new Set<string>();
	const buffers = new Set<ArrayBufferLike>();
	const stack: unknown[] = [value];
	let bytes = 0;
	const str = (s: string) => {
		if (!strings.has(s)) {
			strings.add(s);
			bytes += roundCell(CELL + 24 + s.length);
		}
	};
	while (stack.length > 0) {
		const v = stack.pop();
		if (typeof v === "string") {
			str(v);
			continue;
		}
		if (!v || typeof v !== "object" || seen.has(v)) {
			continue;
		}
		seen.add(v);
		if (ArrayBuffer.isView(v)) {
			bytes += 48;
			if (!buffers.has(v.buffer)) {
				buffers.add(v.buffer);
				bytes += v.buffer.byteLength;
			}
			continue;
		}
		if (v instanceof ArrayBuffer) {
			if (!buffers.has(v)) {
				buffers.add(v);
				bytes += v.byteLength;
			}
			continue;
		}
		if (Array.isArray(v)) {
			bytes += CELL + 16 + 8 * v.length;
			for (const x of v) {
				if (x && (typeof x === "object" || typeof x === "string")) {
					stack.push(x);
				}
			}
			continue;
		}
		if (v instanceof Map) {
			bytes += CELL + 48 + 48 * v.size;
			for (const [k, x] of v) {
				stack.push(k, x);
			}
			continue;
		}
		if (v instanceof Set) {
			bytes += CELL + 48 + 32 * v.size;
			for (const x of v) {
				stack.push(x);
			}
			continue;
		}
		if (v instanceof Blob) {
			bytes += v.size;
			continue;
		}
		let n = 0;
		for (const k in v) {
			if (Object.hasOwn(v, k)) {
				n += 1;
				const x = (v as Record<string, unknown>)[k];
				if (x && (typeof x === "object" || typeof x === "string")) {
					stack.push(x);
				}
			}
		}
		bytes += roundCell(CELL + 8 * Math.max(n, 2));
	}
	return bytes;
};

// THE STAGED GAME'S SIZE, carried on it (as its builder sized it - see
// stager.ts): out of sight of everything that reads it or sends it on.
const SIZE = Symbol("held size");
export const sizedAs = (it: unknown, bytes: number) => {
	if (it && typeof it === "object" && Number.isFinite(bytes)) {
		Object.defineProperty(it, SIZE, {
			value: bytes,
			enumerable: false,
			configurable: true,
		});
	}
};
export const sizeCarried = (it: unknown): number =>
	it && typeof it === "object"
		? (((it as Record<symbol, unknown>)[SIZE] as number | undefined) ?? 0)
		: 0;

// A WORKER'S OWN WORD on what it holds (see serveStaging, serveHeads):
// each kind it counts, and the staged parts it has sized and sent.
// (And its card's pictures and points: a court's.)
export type WorkerHeld = Partial<Record<HeldKind | "card", number>>;
export const workerReport = (): WorkerHeld => {
	const out: WorkerHeld = {};
	for (const [k, v] of Object.entries(heldNow())) {
		out[k as HeldKind] = v.bytes;
	}
	const card = cardHeld();
	if (card) {
		out.card = card.pics + card.points;
	}
	return out;
};

// THE WORKERS UP NOW, by what each is for, and each one's last word.
export type WorkerRole = "builder" | "heads" | "court" | "shows";
// (`atWork`: it has been given something to do - see workerAtWork.)
type Up = { role: WorkerRole; said?: WorkerHeld; atWork?: boolean };
const workersUp = new Map<object, Up>();
// (Told as one goes up, is first at work, or goes down: which, and whether it
// was at work by then.)
type Went = { w: object; role: WorkerRole; up: boolean; atWork: boolean };
type OnWorkers = (went?: Went) => void;
const onWorkers = new Set<OnWorkers>();
export const onWorkersUp = (f: OnWorkers): (() => void) => {
	onWorkers.add(f);
	return () => {
		onWorkers.delete(f);
	};
};
const sayWorkers = (went?: Went) => {
	for (const f of onWorkers) {
		f(went);
	}
};
export const workerUp = (w: object, role: WorkerRole) => {
	workersUp.set(w, { role });
	sayWorkers({ w, role, up: true, atWork: false });
};
export const workerSaid = (w: object, said: WorkerHeld | undefined) => {
	const up = workersUp.get(w);
	if (up && said) {
		up.said = said;
	}
};
export const workerDown = (w: object) => {
	const went = workersUp.get(w);
	if (went && workersUp.delete(w)) {
		sayWorkers({ w, role: went.role, up: false, atWork: !!went.atWork });
	}
};
// (Given something to do: one only started, its code loaded, waits holding next
// to nothing, however long.)
export const workerAtWork = (w: object) => {
	const up = workersUp.get(w);
	if (up && !up.atWork) {
		up.atWork = true;
		sayWorkers({ w, role: up.role, up: true, atWork: true });
	}
};
// THE OTHER SIDE OF THE WALL. A court on a thread of its own shares a tab
// with its page: the builders are the page's, what they and the page hold is
// room the court has not - and what goes by either (see detail.ts, faces.ts:
// the step a phone is drawn at, whether a head is made now) has to go by all
// of it, there as it does on the page. So the page says what is up and held
// there, and the court what it holds here (see far/besides.ts).
export type Elsewhere = {
	builders: number;
	// (A game about to be built there: see buildWaits.)
	waits: boolean;
	// What is held there of what pageRoom counts, bytes.
	bytes: number;
};
let elsewhere: Elsewhere | undefined;
export const tellElsewhere = (e: Elsewhere | undefined) => {
	const was = buildingNow();
	elsewhere = e;
	if (buildingNow() !== was) {
		sayWorkers();
	}
};
// (How many are up now for this.)
export const workersUpAs = (role: WorkerRole): number => {
	let n = role === "builder" ? (elsewhere?.builders ?? 0) : 0;
	for (const up of workersUp.values()) {
		n += up.role === role ? 1 : 0;
	}
	return n;
};

// A GAME TO BE BUILT FOR A PAGE, ITS BUILDER NOT UP YET: held till the
// page's own start is over (see stageCourt.ts START ORDER) - a builder all
// the same as far as the page's room goes (see detail.ts: what the page
// does without while one is up). What this gives back: no longer waiting.
const buildsWaiting = new Set<object>();
export const buildWaits = (): (() => void) => {
	const k = {};
	buildsWaiting.add(k);
	sayWorkers();
	return () => {
		if (buildsWaiting.delete(k)) {
			sayWorkers();
		}
	};
};
// (For a test: none waiting - whatever other tests left waiting.)
export const buildsWaitingClear = () => {
	buildsWaiting.clear();
};
// (A game being built here now, or about to be.)
export const buildingNow = (): boolean =>
	workersUpAs("builder") > 0 || buildsWaiting.size > 0 || !!elsewhere?.waits;

// THE CARD'S OWN COUNT (see gpu/glCount.ts), when the meter keeps one:
// its pictures and points, bytes.
type CardCount = { pics: number; points: number };
// (By each court whose card is counted: several of them on one card, the same
// count.)
const cardCounts = new Map<object, CardCount>();
// (What this gives back: counted no longer by that court.)
export const countCard = (count: CardCount): (() => void) => {
	const court = {};
	cardCounts.set(court, count);
	return () => {
		cardCounts.delete(court);
	};
};
const cardHeld = (): CardCount | undefined => {
	if (cardCounts.size === 0) {
		return undefined;
	}
	const sum = { pics: 0, points: 0 };
	for (const { pics, points } of new Set(cardCounts.values())) {
		sum.pics += pics;
		sum.points += points;
	}
	return sum;
};

// THE PAGE AGAINST ITS WHOLE BUDGET (see phoneBudget.ts): its shares all
// told, less what is counted of them now - the card as far as it is
// counted (all of it with the meter on, its drawing's buffers without);
// bytes, negative over it. A computer: no budget (Infinity).
export const pageRoom = (): number => {
	if (!coarseHere()) {
		return Infinity;
	}
	let budget = 0;
	for (const v of Object.values(PHONE_PAGE_MB)) {
		budget += v;
	}
	return budget * 2 ** 20 - countedHere() - (elsewhere?.bytes ?? 0);
};
// (What is counted here of that budget, bytes.)
export const countedHere = (): number => {
	const h = heldNow();
	const of = (k: HeldKind) => h[k]?.bytes ?? 0;
	const card = cardHeld();
	return (
		(card ? card.pics + card.points : 0) +
		of("buffers") +
		of("canvases") +
		of("pictures") +
		of("heads") +
		of("staged")
	);
};

const MB = 2 ** 20;
const mb = (b: number) => Math.round(b / MB);
// What is counted now, as the log tells it, and its total (MB).
export const heldText = (): { text: string; total: number } => {
	const h = heldNow();
	const of = (k: HeldKind) => h[k]?.bytes ?? 0;
	const nOf = (k: HeldKind) => h[k]?.n ?? 0;
	const parts: string[] = [];
	let total = 0;
	const add = (name: string, bytes: number, more = "") => {
		total += bytes;
		parts.push(`${name} ${mb(bytes)} MB${more}`);
	};
	const card = cardHeld();
	if (card) {
		add(
			"card",
			card.pics + card.points + of("buffers"),
			` (pictures ${mb(card.pics)}, points ${mb(card.points)}, drawing ${mb(of("buffers"))})`,
		);
	} else {
		add("card", of("buffers"), " (drawing only: the meter is off)");
	}
	add("canvases", of("canvases"), ` (${nOf("canvases")})`);
	add("pictures", of("pictures"), ` (${nOf("pictures")})`);
	add("staged game", of("staged"));
	add("heads", of("heads"), ` (${nOf("heads")})`);
	add("sound", of("sound"), ` (${nOf("sound")})`);
	add("data", of("data"));
	// The workers: how many of each, and what they say they hold.
	const roles = new Map<WorkerRole, { n: number; bytes: number }>();
	for (const up of workersUp.values()) {
		const r = roles.get(up.role) ?? { n: 0, bytes: 0 };
		r.n += 1;
		r.bytes += Object.values(up.said ?? {}).reduce((a, b) => a + (b ?? 0), 0);
		roles.set(up.role, r);
	}
	const names: Record<WorkerRole, string> = {
		builder: "builders",
		heads: "heads worker",
		court: "court thread",
		shows: "its frames' thread",
	};
	for (const role of ["builder", "heads", "court", "shows"] as const) {
		const r = roles.get(role);
		add(names[role], r?.bytes ?? 0, ` (${r?.n ?? 0} up, their own counts)`);
	}
	return {
		text: `${parts.join(" · ")} · counted ${mb(total)} MB`,
		total,
	};
};
