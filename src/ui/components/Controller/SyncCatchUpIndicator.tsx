import clsx from "clsx";
import { useEffect, useRef, useState } from "react";
import { PHASE_TEXT } from "../../../common/constants.ts";
import { formatGameDate } from "../../../common/calendarDates.ts";
import type { MpCatchUpBeat } from "../../../common/types.ts";
import { useLocal } from "../../util/local.ts";

// Header indicator shown while this device is draining a large backlog after
// being away (see SyncEngineV2.catchUp): in the bar, how far this catch-up
// has got and about how much longer (from recent throughput); under the bar,
// across the whole width, a progress line and what it just applied - the
// night it reached and its games, a new phase, the news - read from the
// versions themselves (sync/v2/catchUpBeats.ts), in full.

const formatEta = (seconds: number): string => {
	if (seconds < 60) {
		return `~${Math.max(1, Math.round(seconds))}s`;
	}
	if (seconds < 3600) {
		return `~${Math.round(seconds / 60)}m`;
	}
	return `~${Math.round(seconds / 360) / 10}h`;
};

// Shortest time a line stays up, so it can be read in passing.
const BEAT_MS = 700;

const plural = (n: number, word: string) =>
	`${n.toLocaleString()} ${word}${n === 1 ? "" : "s"}`;

const beatText = (beat: MpCatchUpBeat): string => {
	if (beat.news) {
		return beat.news;
	}
	if (beat.phase !== undefined && beat.season !== undefined) {
		const phase = PHASE_TEXT[beat.phase as unknown as keyof typeof PHASE_TEXT];
		if (phase) {
			return `${beat.season} ${phase}`;
		}
	}
	const when =
		beat.date !== undefined
			? formatGameDate(beat.date, "monthDay")
			: beat.day !== undefined
				? `Day ${beat.day}`
				: undefined;
	const pro = beat.games ?? 0;
	const college = beat.collegeGames ?? 0;
	const games =
		pro > 0 && college > 0
			? `${plural(pro, "game")} + ${college.toLocaleString()} college`
			: pro > 0
				? plural(pro, "game")
				: college > 0
					? plural(college, "college game")
					: undefined;
	return [beat.playoffs ? "Playoffs" : undefined, when, games]
		.filter(Boolean)
		.join(" · ");
};

// Of the beats not shown yet, the one to show: the latest news or new phase
// if there was one in there, otherwise the latest.
const pickBeat = (beats: MpCatchUpBeat[], after: number) => {
	const unseen = beats.filter((beat) => beat.seq > after);
	if (unseen.length === 0) {
		return undefined;
	}
	return (
		unseen.findLast(
			(beat) => beat.news !== undefined || beat.phase !== undefined,
		) ?? unseen.at(-1)!
	);
};

export type CatchUpShown = {
	pct: number;
	fraction: number;
	eta: string | undefined;
	line: string;
	lineKey: number;
	title: string;
};

// What the header shows of a catch-up, undefined when there's none. Called
// once, by the bar, for both parts.
export const useCatchUp = (): CatchUpShown | undefined => {
	const { liveGameInProgress, mpCatchUp } = useLocal([
		"liveGameInProgress",
		"mpCatchUp",
	]);

	// Estimate a rate (entries/sec) from the first sample of this drain to now, so
	// the ETA smooths out per-page jitter. Reset whenever a drain starts/ends.
	const anchor = useRef<{ done: number; t: number } | undefined>(undefined);
	const [eta, setEta] = useState<string | undefined>(undefined);

	useEffect(() => {
		if (!mpCatchUp) {
			anchor.current = undefined;
			setEta(undefined);
			return;
		}

		const now = Date.now();
		if (!anchor.current || mpCatchUp.done < anchor.current.done) {
			// New drain (or it restarted) - anchor here, no ETA yet.
			anchor.current = { done: mpCatchUp.done, t: now };
			setEta(undefined);
			return;
		}

		const doneSinceAnchor = mpCatchUp.done - anchor.current.done;
		const elapsed = (now - anchor.current.t) / 1000;
		if (doneSinceAnchor > 0 && elapsed > 1) {
			const rate = doneSinceAnchor / elapsed;
			const remaining = mpCatchUp.total - mpCatchUp.done;
			setEta(rate > 0 ? formatEta(remaining / rate) : undefined);
		}
	}, [mpCatchUp]);

	// The line under it: a new one at most every BEAT_MS, the newest by then.
	const [shown, setShown] = useState<MpCatchUpBeat | undefined>(undefined);
	const shownAt = useRef(0);
	const shownSeq = useRef(0);
	const beats = mpCatchUp?.beats;
	useEffect(() => {
		if (!mpCatchUp) {
			shownSeq.current = 0;
			setShown(undefined);
			return;
		}
		if (!beats) {
			return;
		}
		const show = () => {
			const beat = pickBeat(beats, shownSeq.current);
			if (beat) {
				shownSeq.current = beats.at(-1)!.seq;
				shownAt.current = Date.now();
				setShown(beat);
			}
		};
		const wait = shownAt.current + BEAT_MS - Date.now();
		if (wait <= 0) {
			show();
			return;
		}
		const id = setTimeout(show, wait);
		return () => clearTimeout(id);
	}, [mpCatchUp, beats]);

	if (!mpCatchUp || mpCatchUp.total <= 0) {
		return undefined;
	}

	const fraction = Math.min(1, Math.max(0, mpCatchUp.done / mpCatchUp.total));
	const pct = Math.min(99, Math.floor(fraction * 100));
	const left = mpCatchUp.total - mpCatchUp.done;
	// (Not while a game plays out live here: the results could give it away.)
	const beat = shown && !liveGameInProgress ? shown : undefined;
	const line = beat
		? beatText(beat)
		: left > 0
			? `${plural(left, "change")} to go`
			: "Finishing up";
	return {
		pct,
		fraction,
		eta,
		line,
		lineKey: beat?.seq ?? 0,
		title: `${mpCatchUp.done.toLocaleString()} of ${mpCatchUp.total.toLocaleString()} changes applied${eta ? `, ${eta} left` : ""}`,
	};
};

// In the bar, set like the phase block beside it.
const SyncCatchUpIndicator = ({ catchUp }: { catchUp: CatchUpShown }) => (
	<div className="sync-catchup ms-2 ms-sm-3" title={catchUp.title}>
		<span className="fw-semibold">Catching up</span>
		<span className="sync-catchup-num">
			{catchUp.pct}%{catchUp.eta ? ` · ${catchUp.eta}` : ""}
		</span>
	</div>
);

// Under the bar, the whole width: how far, and what it's on, never cut off.
// (On a wide screen the sidebar is pinned just under the bar's own height:
// the row starts past it.)
export const SyncCatchUpRow = ({
	besideSidebar,
	catchUp,
}: {
	besideSidebar: boolean;
	catchUp: CatchUpShown;
}) => (
	<div
		className={clsx(
			"sync-catchup-row",
			besideSidebar && "sync-catchup-row-beside",
		)}
		role="status"
	>
		<div className="sync-catchup-bar">
			<div style={{ transform: `scaleX(${catchUp.fraction})` }} />
		</div>
		<div className="sync-catchup-line" key={catchUp.lineKey}>
			{catchUp.line}
		</div>
	</div>
);

export default SyncCatchUpIndicator;
