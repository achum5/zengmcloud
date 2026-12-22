import { whenShows } from "../../../../common/scoreBug.ts";
import type { ScoreBugPiece, ScoreBugShow } from "../../../../common/types.ts";

// LETTERING FITTED TO ITS ROOM, the way a broadcast's graphics do it: a
// league's own bug (see CustomScoreBug) is drawn for what it usually says -
// "4TH", "2:17", a three-letter abbreviation - and when it says more ("2OT",
// "FINAL/2OT", "TARGET 132", "WEDNESDAY", a long name) the words are first
// squeezed a little (narrower letters, as tall as ever), then made smaller,
// till they fit what they have: their piece, less what is drawn over it
// beside them (the ESPN clock's pill beside the period), inside the bug, a
// little clear of its edges. And lettering that would run into lettering
// beside it on its line gives way to it: an abbreviation to its score, the
// period to the clocks, a line of words to a record.

// Squeezed to no narrower than this; past it, smaller as well.
const SQUEEZE_MOST = 0.8;
// Clear of what bounds it, a share of its lettering's size; and half the
// height of its capitals, as a share of it.
const CLEAR = 0.1;
const CAPS = 0.36;

type Box = { x: number; y: number; w: number; h: number };

const alphaOf = (c: string) => {
	if (c === "transparent") {
		return 0;
	}
	const m = /^(?:rgba|hsla)\(([^)]*)\)$/.exec(c.trim());
	const a = m?.[1]?.split(/[\s,/]+/).filter(Boolean)[3];
	if (a === undefined) {
		return 1;
	}
	return a.endsWith("%") ? Number(a.slice(0, -1)) / 100 : Number(a);
};

// A piece drawn over lettering beside it: a solid box, a picture - not a
// BONUS mark, which comes and goes, with room made for it.
const covers = (q: ScoreBugPiece) =>
	q.when === undefined &&
	q.blend === undefined &&
	q.show !== "awayBonus" &&
	q.show !== "homeBonus" &&
	(q.opacity === undefined || q.opacity > 0.6) &&
	(q.show === "image" ||
		(q.background !== undefined && alphaOf(q.background) > 0.6));

type Bug = {
	width: number;
	height: number;
	radius?: number;
	pieces: ScoreBugPiece[];
};

// What's under a piece, its edges seen: its own background, or the smallest
// box drawn before it that holds it - or the bug itself.
const panelOf = (bug: Bug, i: number): Box & { r: number } => {
	const p = bug.pieces[i]!;
	if (p.background !== undefined || p.border !== undefined) {
		return { x: p.x, y: p.y, w: p.w, h: p.h, r: p.radius ?? 0 };
	}
	const cx = p.x + p.w / 2;
	const cy = p.y + p.h / 2;
	let best: (Box & { r: number }) | undefined;
	for (let j = 0; j < i; j++) {
		const q = bug.pieces[j]!;
		if (
			q.background === undefined ||
			q.when !== undefined ||
			alphaOf(q.background) <= 0.6 ||
			q.x > cx ||
			q.x + q.w < cx ||
			q.y > cy ||
			q.y + q.h < cy ||
			(best && q.w * q.h >= best.w * best.h)
		) {
			continue;
		}
		best = { x: q.x, y: q.y, w: q.w, h: q.h, r: q.radius ?? 0 };
	}
	return (
		best ?? { x: 0, y: 0, w: bug.width, h: bug.height, r: bug.radius ?? 0 }
	);
};

// WHERE A PIECE'S LETTERING IS CUT OFF: across, its piece's own edges, as
// fitted to them (see roomOf); up and down, the panel it's written on (see
// panelOf) - not its piece's, which a bug draws round the words as they
// usually sit: a round on two lines ("NCAA EAST" over "1ST ROUND") or
// lettering raised in its box reaches past them, and lost the tops of its
// letters. As the insets of a clip-path on its piece, in the bug's units
// (none past its piece: undefined, cut off by its box as ever - and so are
// what isn't lettering: pictures, logos, timeouts and the ball drawn as
// marks, which fill their box).
export const clipOf = (
	bug: Bug,
	i: number,
): { top: number; bottom: number } | undefined => {
	const p = bug.pieces[i]!;
	if (
		p.clip !== undefined ||
		p.hug !== undefined ||
		p.show === "box" ||
		p.show === "image" ||
		p.show.endsWith("Logo") ||
		((p.show.endsWith("Timeouts") || p.show.endsWith("Ball")) &&
			p.text === undefined)
	) {
		return undefined;
	}
	const panel = panelOf(bug, i);
	const top = Math.max(0, p.y - Math.max(0, panel.y));
	const bottom = Math.max(
		0,
		Math.min(bug.height, panel.y + panel.h) - (p.y + p.h),
	);
	return top > 0 || bottom > 0 ? { top, bottom } : undefined;
};

export type Room = {
	// How wide its lettering may be, in the bug's units: clear of what bounds
	// it - and, as drawn, right up to it (`fits`: lettering no wider than
	// that, the bug's own "4TH", is left as drawn).
	room: number;
	fits: number;
	// Which way it is squeezed, toward where it is anchored.
	origin: "left" | "right" | "center";
};

// THE ROOM A PIECE'S LETTERING HAS, from the bug's own plan: its piece, up
// to what's drawn over it beside it and the bug's edge - and clear of an
// edge there to see near where it ends (what's drawn over it, the bug's,
// the panel's under it, a pill's rounded end), not of its piece's own,
// which isn't. (A panel's edge its lettering crosses as drawn is no bound.)
export const roomOf = (bug: Bug, i: number): Room => {
	const p = bug.pieces[i]!;
	const size = p.size ?? 16;
	const origin =
		p.align === "right" ? "right" : p.align === "center" ? "center" : "left";
	const at =
		origin === "left" ? p.x : origin === "right" ? p.x + p.w : p.x + p.w / 2;
	// (Its line of lettering, about as tall as its capitals.)
	const mid = p.y + p.h / 2;
	const half = (Math.min(p.h, size) / 2) * 0.8;
	const gap = size * CLEAR;
	let left = Math.max(0, p.x);
	let right = Math.min(bug.width, p.x + p.w);
	// Edges that show, and how far clear of each to keep.
	const edges: { x: number; clear: number }[] = [
		{ x: 0, clear: gap },
		{ x: bug.width, clear: gap },
	];
	for (let j = i + 1; j < bug.pieces.length; j++) {
		const q = bug.pieces[j]!;
		if (!covers(q)) {
			continue;
		}
		const over = Math.min(q.y + q.h, mid + half) - Math.max(q.y, mid - half);
		if (over < half) {
			continue;
		}
		if (q.x >= at - 0.5) {
			right = Math.min(right, q.x);
			edges.push({ x: q.x, clear: gap });
		} else if (q.x + q.w <= at + 0.5) {
			left = Math.max(left, q.x + q.w);
			edges.push({ x: q.x + q.w, clear: gap });
		}
	}
	// (A rounded end - a pill's, a disc's - clear of where it curves in
	// across the capitals.)
	const panel = panelOf(bug, i);
	const r = Math.min(panel.r, panel.h / 2, panel.w / 2);
	const caps = size * CAPS;
	const round = gap + (caps >= r ? r : r - Math.sqrt(r * r - caps * caps));
	edges.push(
		{ x: panel.x, clear: round },
		{ x: panel.x + panel.w, clear: round },
	);
	let leftClear = left;
	let rightClear = right;
	for (const e of edges) {
		if (e.x >= at - 0.5 && Math.abs(e.x - right) <= e.clear) {
			rightClear = Math.min(rightClear, e.x - e.clear);
		}
		if (e.x <= at + 0.5 && Math.abs(e.x - left) <= e.clear) {
			leftClear = Math.max(leftClear, e.x + e.clear);
		}
	}
	const within = (l: number, r: number) =>
		origin === "left"
			? r - Math.max(at, l)
			: origin === "right"
				? Math.min(at, r) - l
				: 2 * Math.min(at - l, r - at);
	// (Nothing much left beside what's drawn over it: its own box, as
	// drawn.)
	const least = p.w * 0.3;
	const fits = within(left, right);
	if (fits < least) {
		return { room: p.w, fits: p.w, origin };
	}
	return { room: Math.max(within(leftClear, rightClear), least), fits, origin };
};

const ORIGINS = { left: "0 50%", right: "100% 50%", center: "50% 50%" };

type Rect = { l: number; r: number; t: number; b: number };

// The stage a bug's pieces are laid out on, a px to a unit - and how much
// it is shrunk or grown, drawn.
const scaleOf = (stage: HTMLElement) =>
	stage.getBoundingClientRect().width / (stage.offsetWidth || 1);

// An element's lettering as drawn, in its bug's units (undefined if it
// isn't now - hidden, say).
const inkOf = (el: HTMLElement): Rect | undefined => {
	const stage = el.closest<HTMLElement>("[data-stage]");
	if (!stage || typeof document === "undefined") {
		return undefined;
	}
	const scale = scaleOf(stage);
	if (!(scale > 0)) {
		return undefined;
	}
	const at = stage.getBoundingClientRect();
	const range = document.createRange();
	range.selectNodeContents(el);
	let ink: Rect | undefined;
	for (const r of range.getClientRects()) {
		if (r.width < 0.5) {
			continue;
		}
		const u = {
			l: (r.left - at.left) / scale,
			r: (r.right - at.left) / scale,
			t: (r.top - at.top) / scale,
			b: (r.bottom - at.top) / scale,
		};
		ink = ink
			? {
					l: Math.min(ink.l, u.l),
					r: Math.max(ink.r, u.r),
					t: Math.min(ink.t, u.t),
					b: Math.max(ink.b, u.b),
				}
			: u;
	}
	return ink;
};

const widthOf = (el: HTMLElement) => {
	const ink = inkOf(el);
	return ink ? ink.r - ink.l : 0;
};

// FITTED NOW: an element with its room on it (data-room, data-fits,
// data-origin; with data-squeeze="no", made smaller only - its box is drawn
// with it), or to less room than that, `room`.
export const fitText = (el: HTMLElement, less?: number) => {
	const room = less ?? Number(el.dataset.room);
	if (!(room > 0)) {
		return true;
	}
	el.style.fontSize = "";
	el.style.scale = "";
	const wide = widthOf(el);
	if (wide <= 0) {
		return false;
	}
	if (wide <= (less ?? Math.max(room, Number(el.dataset.fits) || 0))) {
		return true;
	}
	const squeeze = el.dataset.squeeze !== "no";
	const most = Number(el.dataset.most) || SQUEEZE_MOST;
	let by = room / wide;
	if (!squeeze || by < most) {
		el.style.fontSize = `${squeeze ? by / most : by}em`;
		const now = widthOf(el);
		by = now > 0 ? room / now : 1;
		if (!squeeze && by < 1) {
			// (Letter spacing, which doesn't shrink with it.)
			const size = Number.parseFloat(el.style.fontSize);
			el.style.fontSize = `${size * by}em`;
		}
	}
	if (squeeze && by < 1) {
		el.style.scale = `${by} 1`;
		el.style.transformOrigin =
			ORIGINS[(el.dataset.origin as Room["origin"]) ?? "center"] ??
			ORIGINS.center;
	}
	return true;
};

// Lettering fitted together (a matchup's two names): all of it as small and
// as squeezed as the tightest fit of it.
export const fitTogether = (els: HTMLElement[]) => {
	let tight: HTMLElement | undefined;
	let least = 1;
	for (const el of els) {
		const by =
			(Number.parseFloat(el.style.fontSize) || 1) *
			(Number.parseFloat(el.style.scale) || 1);
		if (by < least) {
			least = by;
			tight = el;
		}
	}
	if (!tight) {
		return;
	}
	for (const el of els) {
		if (el !== tight) {
			el.style.fontSize = tight.style.fontSize;
			el.style.scale = tight.style.scale;
			el.style.transformOrigin =
				ORIGINS[(el.dataset.origin as Room["origin"]) ?? "center"] ??
				ORIGINS.center;
		}
	}
};

// WHO GIVES WAY to whom, where two run into each other: the scores to
// nobody, then the clocks, the period, the teams' names, their records,
// the words of the series or the night. (The fouls and BONUS marks are
// placed to share their room, and aren't in it.)
const PRIORITY: Partial<Record<ScoreBugShow, number>> = {
	awayScore: 100,
	homeScore: 100,
	clock: 90,
	shotClock: 85,
	break: 80,
	period: 80,
	awayAbbrev: 70,
	homeAbbrev: 70,
	awayName: 68,
	homeName: 68,
	awayRegion: 66,
	homeRegion: 66,
	homeLead: 60,
	awayRecord: 50,
	homeRecord: 50,
	series: 45,
	text: 40,
	awayTimeouts: 35,
	homeTimeouts: 35,
};
export const priorityOf = (show: ScoreBugShow) => PRIORITY[show];

type Neighbor = { el: HTMLElement; ink: Rect; size: number; prio: number };

const pieceOf = (el: HTMLElement) => el.closest<HTMLElement>("[data-piece]");
const STATES = [false, true].flatMap((away) =>
	[false, true].flatMap((home) =>
		[false, true].flatMap((shot) =>
			[false, true].map((play) => ({ away, home, shot, play })),
		),
	),
);
// (Two pieces never shown at once - the records, and the timeouts in their
// place once a side is in the bonus.)
const together = (a: HTMLElement, b: HTMLElement) => {
	const wa = pieceOf(a)?.dataset.when;
	const wb = pieceOf(b)?.dataset.when;
	return STATES.some((now) => whenShows(wa, now) && whenShows(wb, now));
};
const sizeOf = (el: HTMLElement) =>
	Number.parseFloat(getComputedStyle(el).fontSize) || 0;
// (Its line, about as tall as its capitals: not the room under them a
// small line under it sits in.)
const band = (n: Neighbor) => {
	const mid = (n.ink.t + n.ink.b) / 2;
	return { t: mid - n.size * 0.3, b: mid + n.size * 0.3 };
};

// What lettering on its line leaves it, toward where it grows.
const giveWay = (me: Neighbor, others: Neighbor[]) => {
	const box = pieceOf(me.el)?.getBoundingClientRect();
	const stage = me.el.closest<HTMLElement>("[data-stage]");
	if (!box || !stage) {
		return;
	}
	const scale = scaleOf(stage);
	const at = stage.getBoundingClientRect();
	const origin = (me.el.dataset.origin as Room["origin"]) ?? "center";
	const anchor =
		((origin === "left"
			? box.left
			: origin === "right"
				? box.right
				: (box.left + box.right) / 2) -
			at.left) /
		scale;
	const mine = band(me);
	let left = -Infinity;
	let right = Infinity;
	let hit = false;
	for (const o of others) {
		if (o.el === me.el || !together(me.el, o.el)) {
			continue;
		}
		const theirs = band(o);
		const over = Math.min(mine.b, theirs.b) - Math.max(mine.t, theirs.t);
		if (over < 0.3 * Math.min(mine.b - mine.t, theirs.b - theirs.t)) {
			continue;
		}
		if (o.ink.l >= anchor - 0.5) {
			right = Math.min(right, o.ink.l);
		} else if (o.ink.r <= anchor + 0.5) {
			left = Math.max(left, o.ink.r);
		} else {
			continue;
		}
		if (Math.min(me.ink.r, o.ink.r) - Math.max(me.ink.l, o.ink.l) > 0.5) {
			hit = true;
		}
	}
	if (!hit) {
		return;
	}
	const gap = me.size * CLEAR * 1.5;
	const l = left + gap;
	const r = right - gap;
	const room =
		origin === "left"
			? r - anchor
			: origin === "right"
				? anchor - l
				: 2 * Math.min(anchor - l, r - anchor);
	const own = Number(me.el.dataset.room);
	fitText(me.el, Math.max(Math.min(own, room), own * 0.25));
};

const neighbor = (el: HTMLElement, prio: number): Neighbor | undefined => {
	if (getComputedStyle(el).visibility === "hidden") {
		return undefined;
	}
	const ink = inkOf(el);
	return ink && { el, ink, size: sizeOf(el), prio };
};

// The most a clock written by the frame loop takes up, saying what it
// usually does (data-probe: "12:00|59.9") - whatever it says now.
const probed = (el: HTMLElement, prio: number): Neighbor | undefined => {
	const box = pieceOf(el);
	const stage = el.closest<HTMLElement>("[data-stage]");
	if (!box || !stage) {
		return undefined;
	}
	const was = {
		text: el.textContent,
		display: el.style.display,
		size: el.style.fontSize,
		scale: el.style.scale,
	};
	el.style.display = el.style.display === "none" ? "flex" : el.style.display;
	el.style.fontSize = "";
	el.style.scale = "";
	let wide = 0;
	for (const text of [was.text ?? "", ...(el.dataset.probe ?? "").split("|")]) {
		el.textContent = text;
		wide = Math.max(wide, widthOf(el));
	}
	const size = sizeOf(el);
	el.textContent = was.text;
	Object.assign(el.style, {
		display: was.display,
		fontSize: was.size,
		scale: was.scale,
	});
	const room = Number(el.dataset.room);
	wide = Math.min(wide, room > 0 ? room : wide);
	if (!(wide > 0)) {
		return undefined;
	}
	const scale = scaleOf(stage);
	const at = stage.getBoundingClientRect();
	const b = box.getBoundingClientRect();
	const l = (b.left - at.left) / scale;
	const r = (b.right - at.left) / scale;
	const mid = (b.top + b.bottom) / 2 / scale - at.top / scale;
	const origin = el.dataset.origin ?? "center";
	const x =
		origin === "left" ? l : origin === "right" ? r - wide : (l + r - wide) / 2;
	return {
		el,
		ink: { l: x, r: x + wide, t: mid - size / 2, b: mid + size / 2 },
		size,
		prio,
	};
};

const lettering = (stage: HTMLElement) =>
	[...stage.querySelectorAll<HTMLElement>("[data-prio]")].map((el) => ({
		el,
		prio: Number(el.dataset.prio),
	}));

// A clock written by the frame loop saying more than it usually does
// ("TARGET 132"), giving way to what's beside it.
const giveWayWritten = (el: HTMLElement) => {
	const stage = el.closest<HTMLElement>("[data-stage]");
	const me = stage && neighbor(el, Number(el.dataset.prio));
	if (!stage || !me) {
		return;
	}
	const others = lettering(stage)
		.filter((o) => o.el !== el)
		.map((o) => neighbor(o.el, o.prio))
		.filter((o): o is Neighbor => o !== undefined);
	giveWay(me, others);
};

// Fitted as the frame loop writes it (the clock, the fouls): measured again
// only when its shape changes - "2:17" to "59.9" to "FINAL/2OT" - not every
// tenth of a second. (Its figures are all one width unless the bug says
// otherwise: data-proportional, fitted at every change.)
export const fitWritten = (el: HTMLElement) => {
	if (el.dataset?.room === undefined) {
		return;
	}
	const text = el.textContent ?? "";
	const shape =
		el.dataset.proportional === undefined ? text.replace(/\d/g, "0") : text;
	if (shape === el.dataset.fitShape) {
		return;
	}
	if (fitText(el)) {
		el.dataset.fitShape = shape;
		if (el.dataset.probe !== undefined && el.dataset.prio !== undefined) {
			giveWayWritten(el);
		}
	} else {
		delete el.dataset.fitShape;
	}
};

// LETTERING'S INK: where its letters are drawn - not the room the font sets
// them in, which can be more than they take (an arrow's glyph has room to
// spare on one side) - in its bug's units, from the font's own measures of
// what it says, laid on where the page put it. With the middle of its
// capitals, its size and the width of a space in it.
type Ink = Rect & { caps: number; size: number; space: number };

let measurer: CanvasRenderingContext2D | null | undefined;
const measuring = () => {
	if (measurer === undefined) {
		measurer =
			typeof document === "undefined"
				? null
				: document.createElement("canvas").getContext("2d");
	}
	return measurer;
};

export const inkOfLetters = (el: HTMLElement): Ink | undefined => {
	const stage = el.closest<HTMLElement>("[data-stage]");
	const g = measuring();
	if (!stage || !g) {
		return undefined;
	}
	const scale = scaleOf(stage);
	if (!(scale > 0)) {
		return undefined;
	}
	const at = stage.getBoundingClientRect();
	let ink: Ink | undefined;
	const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
	for (let node = walker.nextNode(); node; node = walker.nextNode()) {
		const host = node.parentElement;
		const said = node.nodeValue ?? "";
		if (!host || said.trim() === "") {
			continue;
		}
		const range = document.createRange();
		range.selectNodeContents(node);
		const rects = [...range.getClientRects()].filter((r) => r.width >= 0.5);
		if (rects.length === 0) {
			continue;
		}
		// (Its run as the page set it, in the bug's units.)
		const l = (Math.min(...rects.map((r) => r.left)) - at.left) / scale;
		const r = (Math.max(...rects.map((r) => r.right)) - at.left) / scale;
		const t = (Math.min(...rects.map((r) => r.top)) - at.top) / scale;
		const b = (Math.max(...rects.map((r) => r.bottom)) - at.top) / scale;
		const style = getComputedStyle(host);
		const size = Number.parseFloat(style.fontSize) || 16;
		g.font = `${style.fontStyle} ${style.fontWeight} ${size}px ${style.fontFamily}`;
		const text =
			style.textTransform === "uppercase"
				? said.toUpperCase()
				: style.textTransform === "lowercase"
					? said.toLowerCase()
					: said;
		const spacing = Number.parseFloat(style.letterSpacing) || 0;
		const m = g.measureText(text);
		const letters = [...text].length;
		const set = m.width + letters * spacing;
		const font = m.fontBoundingBoxAscent + m.fontBoundingBoxDescent;
		// (Squeezed, made smaller, as fitted: what the font measures, laid on
		// the run as drawn.)
		const sx = set > 0 && rects.length === 1 ? (r - l) / set : undefined;
		const sy = font > 0 && rects.length === 1 ? (b - t) / font : undefined;
		const base =
			sy === undefined ? undefined : t + m.fontBoundingBoxAscent * sy;
		const run: Ink =
			sx === undefined || sy === undefined || base === undefined
				? { l, r, t, b, caps: (t + b) / 2, size, space: size / 4 }
				: {
						l: l - m.actualBoundingBoxLeft * sx,
						r: l + (m.actualBoundingBoxRight + (letters - 1) * spacing) * sx,
						t: base - m.actualBoundingBoxAscent * sy,
						b: base + m.actualBoundingBoxDescent * sy,
						caps: base - (g.measureText("H").actualBoundingBoxAscent * sy) / 2,
						size,
						space: (g.measureText(" ").width + spacing) * sx,
					};
		ink = ink
			? {
					l: Math.min(ink.l, run.l),
					r: Math.max(ink.r, run.r),
					t: Math.min(ink.t, run.t),
					b: Math.max(ink.b, run.b),
					// (A line of runs: its biggest's.)
					...(run.size > ink.size
						? { caps: run.caps, size: run.size, space: run.space }
						: { caps: ink.caps, size: ink.size, space: ink.space }),
				}
			: run;
	}
	return ink;
};

// MARKS BESIDE THE WORDS THEY GO WITH: a BONUS mark drawn as lettering alone
// - an arrow pointing at the side in the bonus, beside the word (Prime's
// "◂ BONUS ▸") - sits a space clear of the lettering it's beside on its
// line, the way a word follows a word, and centered on its capitals:
// placed by where their letters are drawn, whatever a font makes of the
// boxes a bug drew them in. Beside it is on its line and nearer it than the
// size of either. (Not beside what's shown only before the bonus, another
// mark, what the frame loop writes or what moves over for the bonus itself.)
const BESIDE = 1;
export const placeMarks = (stage: HTMLElement) => {
	const marks = [...stage.querySelectorAll<HTMLElement>("[data-mark]")];
	if (marks.length === 0) {
		return;
	}
	for (const mark of marks) {
		const piece = pieceOf(mark);
		if (piece) {
			piece.style.transform = "";
		}
	}
	const words = [...stage.querySelectorAll<HTMLElement>("[data-piece]")]
		.filter(
			(piece) =>
				piece.dataset.when !== "noBonus" &&
				piece.dataset.shift === undefined &&
				!piece.querySelector("[data-bonus], [data-written]"),
		)
		.map(inkOfLetters)
		.filter((ink): ink is Ink => ink !== undefined);
	for (const mark of marks) {
		const piece = pieceOf(mark);
		const me = inkOfLetters(mark);
		if (!piece || !me) {
			continue;
		}
		let beside: { word: Ink; gap: number; before: boolean } | undefined;
		for (const word of words) {
			const over = Math.min(me.b, word.b) - Math.max(me.t, word.t);
			if (over < 0.5 * Math.min(me.b - me.t, word.b - word.t)) {
				continue;
			}
			const before = me.l + me.r < word.l + word.r;
			const gap = before ? word.l - me.r : me.l - word.r;
			if (
				gap > BESIDE * Math.min(me.size, word.size) ||
				(beside && gap >= beside.gap)
			) {
				continue;
			}
			beside = { word, gap, before };
		}
		if (!beside) {
			continue;
		}
		const { word, before } = beside;
		const dx = before ? word.l - word.space - me.r : word.r + word.space - me.l;
		const dy = word.caps - (me.t + me.b) / 2;
		if (Math.abs(dx) >= 0.05 || Math.abs(dy) >= 0.05) {
			piece.style.transform = `translate(${dx}px, ${dy}px)`;
		}
	}
};

// THE WHOLE BUG FITTED: each piece's lettering to its own room, its scores
// (`scores`: see CustomScoreBug), then the rest giving way where they run
// into each other - to the scores, to the clocks as they usually read, and
// to each other, the less important giving way - and its marks set beside
// their words.
export const settleBug = (
	stage: HTMLElement,
	scores: (stage: HTMLElement) => void,
) => {
	const fitted = [...stage.querySelectorAll<HTMLElement>("[data-room]")];
	for (const el of fitted) {
		delete el.dataset.fitShape;
		fitText(el);
	}
	scores(stage);
	const all = lettering(stage);
	const placed: Neighbor[] = [];
	for (const { el, prio } of all) {
		const n =
			el.dataset.probe !== undefined
				? probed(el, prio)
				: el.dataset.room === undefined
					? neighbor(el, prio)
					: undefined;
		if (n) {
			placed.push(n);
		}
	}
	const giving = all
		.filter(
			({ el }) =>
				el.dataset.room !== undefined && el.dataset.probe === undefined,
		)
		.sort((a, b) => b.prio - a.prio);
	for (const { el, prio } of giving) {
		const me = neighbor(el, prio);
		if (!me) {
			continue;
		}
		giveWay(
			me,
			placed.filter((o) => o.prio >= prio),
		);
		const now = neighbor(el, prio);
		if (now) {
			placed.push(now);
		}
	}
	// (What the frame loop writes - the clocks, the fouls - as it reads
	// now, fitted: and the clocks giving way, saying more than they usually
	// do.)
	for (const el of fitted) {
		if (el.dataset.written !== undefined) {
			fitWritten(el);
		}
	}
	placeMarks(stage);
};
