import type { CourtTimeline } from "./director.ts";
import type { KeySegment } from "./keyPlays.ts";
import { clipStopAt } from "./playback.ts";
import { snapForCursor } from "./timeline.ts";

// A RECAP'S PLAYS OF A GAME (see the Nightly Recap), shown as they happened
// in it: each the very stretch of the game a clip of it shows (see
// HighlightClip) - from the end of the line before its first line to a
// moment past its last, a play shown again shown again - one after another,
// played by the key plays' machinery (see show.ts), the page caught up to
// each as it starts. Each play's lines: from its first to one past its last.
export type RecapPick = { from: number; to: number };
// (Two this close are shown as one: no dip to black and straight back.)
const JOIN_MS = 1500;

export const planPicks = (
	// (Staged through `upTo` of the events, if not the whole game: only the
	// plays in that much of it - see parts.ts.)
	tl: CourtTimeline & { upTo?: number },
	events: readonly unknown[],
	picks: readonly RecapPick[],
): KeySegment[] => {
	const staged = Math.min(events.length, tl.upTo ?? Infinity);
	const out: KeySegment[] = [];
	for (const p of [...picks].sort((a, b) => a.from - b.from)) {
		if (p.to > staged) {
			break;
		}
		const t0 = snapForCursor(tl, p.from);
		const t1 = clipStopAt(tl, p.to);
		// (One run on into the next: shown as one, through the time
		// between - the page caught up to the first's first line.)
		const prev = out.at(-1);
		if (prev && t0 <= prev.t1 + JOIN_MS) {
			prev.t1 = Math.max(prev.t1, t1);
			continue;
		}
		// (Shown the way it happened, a play shown again too: see show.ts.)
		out.push({ t0, t1, cursor: p.from, close: true });
	}
	return out;
};
