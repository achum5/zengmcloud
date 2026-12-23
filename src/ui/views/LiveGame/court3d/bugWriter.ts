import { createRef, useState } from "react";
import { ordinalSuffix, whenShows } from "../../../../common/scoreBug.ts";
import type { BugRefs } from "./ScoreBug.tsx";
import { SHOT_LOW_INK } from "./scoreBug.ts";
import { fitWritten } from "./fitText.ts";

// THE SCORE BUG AS THE FRAMES HAVE IT, any sport's (see ScoreBug): what on
// it changes from moment to moment - the game clock, the clock after it,
// each side's fouls, which side has the ball, football's down and distance
// - written straight into it by the frame loop, not rendered, and only
// what has changed since it last was.

export type BugNow = {
	clock: string;
	// The clock after the game clock (the shot clock, the play clock): ""
	// none, off the bug. `low`: in its last seconds - in red.
	shot: string;
	low: boolean;
	// Each side's fouls this period, or BONUS, in the bug's order (visitors
	// first) - where the sport keeps them. And as numbers, and whether each
	// side is in the bonus, for a league's own bug to put its own way.
	fouls?: [string, string];
	counts?: [number, number];
	bonus?: [boolean, boolean];
	// The side with the ball, in the bug's order (-1 neither).
	ball: number;
	// The down and distance, where the sport has them - and `flag`, a flag
	// out on the play: FLAG in their place.
	down?: string;
	flag?: boolean;
	// A call being looked at again, and how it came out: whose side it is
	// said of, in the bug's order, and what is said (see reviewSays).
	note?: { side?: 0 | 1; says: string };
};

// The bug's elements the frames write into, one set a game for good: the
// clocks, each side's fouls and the ball's mark ([visitors, home]) - and,
// `down`, the down and distance.
export const useBugRefs = (down = false): BugRefs =>
	useState((): BugRefs => ({
		clock: createRef(),
		shot: createRef(),
		fouls: [createRef(), createRef()],
		ball: [createRef(), createRef()],
		bonus: [createRef(), createRef()],
		bug: createRef(),
		break: createRef(),
		note: createRef(),
		...(down ? { down: createRef() } : {}),
	}))[0];

// What was last written, and into which of the bug's elements: a new bug in
// its place (the league's own put up, say) is written afresh.
export type BugShown = {
	into: (HTMLElement | null)[];
	clock: string;
	// (A "break" piece's word: "" while a period's on.)
	break: string;
	shot: string;
	// The clock after the game clock's own color, kept while it shows red.
	shotInk: string | undefined;
	fouls: [string, string];
	bonus: [boolean, boolean];
	// Which sides are in the bonus, as the bug's pieces shown only before or
	// after it have it ("" not yet written).
	when: string;
	ball: number;
	down: string;
	note: string;
};

export const bugShown = (): BugShown => ({
	into: [],
	clock: "",
	break: "",
	shot: "",
	shotInk: undefined,
	fouls: ["", ""],
	bonus: [false, false],
	when: "",
	ball: -1,
	down: "",
	note: "",
});

// A league's own bug's way with the clocks (data-colon): under a minute,
// ":09.2" - and the shot clock ":24".
const withColon = (el: HTMLElement, text: string) => {
	if (el.dataset.colon === undefined) {
		return text;
	}
	const m = /^(\d+)(\.\d)?$/.exec(text);
	if (!m || (m[2] !== undefined && el.dataset.colon === "shot")) {
		return text;
	}
	return `:${m[1]!.padStart(2, "0")}${m[2] ?? ""}`;
};

// A side's fouls as a league's own bug puts them (data-fmt, "FOULS: {n}";
// data-limit, once the other side is in the bonus) - or as they come.
const foulsText = (
	el: HTMLElement,
	now: BugNow,
	i: 0 | 1,
): string | undefined => {
	const { fmt, limit } = el.dataset;
	if ((fmt === undefined && limit === undefined) || !now.counts) {
		return now.fouls?.[i];
	}
	if (limit !== undefined && now.bonus?.[i === 0 ? 1 : 0]) {
		return limit;
	}
	const n = now.counts[i];
	// ({tally}: a stroke for each foul - nothing said till there's one.)
	if (fmt?.includes("{tally}") && n === 0) {
		return "";
	}
	return (fmt ?? "FOULS {n}")
		.replace("{n}", String(n))
		.replace("{tally}", "I".repeat(n));
};

// Where the clock was, no period on: HALF, "END Q1", "FINAL/OT" (see
// finalText, breakText).
const isBreakWord = (clock: string) => /^(END|FINAL|HALF)\b/.test(clock);
// The word as a bug's "break" piece puts it: the quarter just ended "1ST"
// - and, its `lines` 2 (data-two, the size of both), under END.
const writeBreak = (el: HTMLElement, clock: string) => {
	const text = clock.replace(
		/^END [A-Z](\d+)$/,
		(_, n: string) => `END ${n}${ordinalSuffix(Number(n)).toUpperCase()}`,
	);
	const two = el.dataset.two;
	if (two !== undefined && text.startsWith("END ")) {
		const lines = document.createElement("span");
		lines.textContent = text.replace(" ", "\n");
		Object.assign(lines.style, {
			display: "block",
			whiteSpace: "pre",
			textAlign: "center",
			lineHeight: "0.92",
			fontSize: two,
		});
		el.replaceChildren(lines);
	} else {
		el.textContent = text;
	}
	fitWritten(el);
};

const BONUS_INK = "#f2c14e";
const FLAG_BG = "#f4cb16";
const FLAG_INK = "#141414";
const FLAG_PAD = "0.1em 0.45em";

export const writeBug = (refs: BugRefs, shown: BugShown, now: BugNow) => {
	const into = [
		refs.clock.current,
		refs.shot.current,
		refs.fouls[0].current,
		refs.fouls[1].current,
		refs.ball[0].current,
		refs.ball[1].current,
		refs.down?.current ?? null,
		refs.bonus?.[0].current ?? null,
		refs.bonus?.[1].current ?? null,
		refs.bug?.current ?? null,
		refs.break?.current ?? null,
		refs.note?.current ?? null,
	];
	if (into.some((el, i) => el !== shown.into[i])) {
		Object.assign(shown, bugShown(), { into });
	}
	const clockEl = refs.clock.current;
	if (now.clock !== shown.clock && clockEl) {
		shown.clock = now.clock;
		clockEl.textContent = withColon(clockEl, now.clock);
		// (A league's own bug's fitted to its room: "FINAL/2OT".)
		fitWritten(clockEl);
	}
	const breakEl = refs.break?.current;
	const word = isBreakWord(now.clock) ? now.clock : "";
	if (breakEl && word !== shown.break) {
		shown.break = word;
		writeBreak(breakEl, word);
	}
	const noteEl = refs.note?.current;
	const side = now.note?.side;
	const note = now.note
		? `${side === undefined ? "" : `${noteEl?.dataset[side === 0 ? "away" : "home"] ?? ""} `}${now.note.says}`
		: "";
	if (noteEl && note !== shown.note) {
		shown.note = note;
		noteEl.textContent = note;
		noteEl.style.display = note ? "block" : "none";
	}
	const shotEl = refs.shot.current;
	if (now.shot !== shown.shot && shotEl) {
		shown.shot = now.shot;
		shotEl.textContent = withColon(shotEl, now.shot);
		shotEl.style.display = now.shot ? "flex" : "none";
		fitWritten(shotEl);
		// (Red in its last seconds - and back to its own color after. A
		// league's own bug says its own way: data-low, data-low-background,
		// and from when, data-low-at.)
		const lowAt = shotEl.dataset.lowAt;
		const low =
			lowAt === undefined || lowAt === ""
				? now.low
				: now.shot !== "" && Number(now.shot) < Number(lowAt);
		shown.shotInk ??= shotEl.style.color;
		shotEl.style.color = low
			? (shotEl.dataset.low ?? SHOT_LOW_INK)
			: shown.shotInk;
		if (shotEl.dataset.lowBackground !== undefined) {
			shotEl.style.background = low
				? shotEl.dataset.lowBackground
				: (shotEl.dataset.background ?? "");
		}
	}
	if (now.fouls) {
		([0, 1] as const).forEach((i) => {
			const el = refs.fouls[i].current;
			const text = el ? foulsText(el, now, i) : undefined;
			if (el && text !== undefined && text !== shown.fouls[i]) {
				shown.fouls[i] = text;
				el.textContent = text;
				fitWritten(el);
				el.style.color =
					text === "BONUS" && el.dataset.fmt === undefined ? BONUS_INK : "";
			}
		});
	}
	([0, 1] as const).forEach((i) => {
		const el = refs.bonus?.[i].current;
		const on = now.bonus?.[i] === true;
		if (el && on !== shown.bonus[i]) {
			shown.bonus[i] = on;
			// (Its piece's own `when` still hides it.)
			el.style.visibility = on ? "" : "hidden";
			// (Its fouls moved over to make room, where the bug says.)
			const fouls = refs.fouls[i].current;
			const shift = fouls?.dataset.bonusShift;
			if (fouls && shift !== undefined) {
				fouls.style.translate = on ? shift : "";
			}
		}
	});
	const bugEl = refs.bug?.current;
	const bonus = [now.bonus?.[0] === true, now.bonus?.[1] === true];
	const state = {
		away: bonus[0]!,
		home: bonus[1]!,
		shot: now.shot !== "",
		play: word === "",
	};
	const when = JSON.stringify(state);
	if (bugEl && when !== shown.when) {
		shown.when = when;
		for (const el of bugEl.querySelectorAll<HTMLElement>("[data-when]")) {
			el.style.visibility = whenShows(el.dataset.when, state) ? "" : "hidden";
		}
		// Pieces moved over while their side's BONUS mark shows (data-shift,
		// data-side) - every piece looked at, so none is left moved that a
		// bug put in its place no longer moves.
		for (const el of bugEl.firstElementChild?.children ?? []) {
			const { shift, side } = (el as HTMLElement).dataset;
			const on =
				shift !== undefined &&
				(side === "away" ? bonus[0] : side === "home" ? bonus[1] : false);
			(el as HTMLElement).style.translate = on ? shift : "";
		}
	}
	if (now.ball !== shown.ball) {
		shown.ball = now.ball;
		refs.ball.forEach((ref, i) => {
			if (ref.current) {
				ref.current.style.visibility = i === now.ball ? "visible" : "hidden";
			}
		});
	}
	const downEl = refs.down?.current;
	if (now.down !== undefined && downEl) {
		const down = now.flag ? "FLAG" : now.down;
		if (down !== shown.down) {
			shown.down = down;
			downEl.textContent = down;
			// (A league's own bug's bare text given a box of its own.)
			const st = downEl.style;
			downEl.dataset.was ??= [st.background, st.color, st.padding].join("|");
			const [bg, ink, pad] = downEl.dataset.was.split("|");
			const flag = now.flag === true;
			st.background = flag ? FLAG_BG : (bg ?? "");
			st.color = flag ? FLAG_INK : (ink ?? "");
			st.fontWeight = flag ? "700" : "";
			st.padding = flag && !pad ? FLAG_PAD : (pad ?? "");
			st.borderRadius = flag && !pad ? "0.15em" : "";
		}
	}
};

// The game clock alone, as the page keeps it, while there is no picture yet
// to write it.
export const writePageClock = (refs: BugRefs, text: string) => {
	const el = refs.clock.current;
	if (el) {
		el.textContent = text;
	}
};
