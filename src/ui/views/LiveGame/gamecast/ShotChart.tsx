// THE SHOT CHART: every shot where the 3D court had it let go from (see
// shots.ts), each team's on a half court of its own, seen from up behind
// half court (see shotView.ts) - a green dot for one made, a red cross for
// one missed; and each, pointed at, its flight to the rim and the play it
// was.

import {
	type CSSProperties,
	type MouseEvent,
	type ReactNode,
	useMemo,
	useRef,
	useState,
} from "react";
import { TeamLogoInline } from "../../../components/TeamLogoInline.tsx";
import { helpers } from "../../../util/helpers.ts";
import { intoView } from "./HighlightClip.tsx";
import { periodLabel, type FeedEntry, type FeedRow } from "./playFeed.ts";
import type { ShotSpot } from "./shots.ts";
import { schoolSideSid } from "../../../../common/college.ts";
import { courtMarksFor } from "../../../../common/courtMarks.ts";
import { ShotCourt } from "./ShotCourt.tsx";
import {
	FLOOR_SQUASH,
	flightOf,
	pathOf,
	type Point,
	shotFeet,
	shotPoint,
	VIEW,
} from "./shotView.ts";

// The marks' size, in the chart's own feet, and how near one the pointer
// has to be.
const DOT = 0.85;
const CROSS = 0.62;
const NEAR = 2.2;

const crossAt = ([x, y]: Point) => {
	const dy = CROSS * FLOOR_SQUASH;
	return (
		pathOf([
			[x - CROSS, y - dy],
			[x + CROSS, y + dy],
		]) +
		pathOf([
			[x - CROSS, y + dy],
			[x + CROSS, y - dy],
		])
	);
};

const Made = ({ at: [x, y] }: { at: Point }) => (
	<ellipse
		className="shot-made"
		cx={x}
		cy={y}
		rx={DOT}
		ry={DOT * FLOOR_SQUASH}
	/>
);
// (Its dark edge, and the cross on it.)
const Missed = ({ d }: { d: string }) => (
	<>
		<path className="shot-missed-edge" d={d} />
		<path className="shot-missed" d={d} />
	</>
);

type Placed = { i: number; spot: ShotSpot; at: Point };

// One team's half of it.
const HalfCourt = ({
	placed,
	shown,
	onPoint,
	onPick,
	children,
}: {
	placed: Placed[];
	// The one pointed at or picked.
	shown: Placed | undefined;
	onPoint: (i: number | undefined) => void;
	onPick: (i: number | undefined) => void;
	// The floor.
	children: ReactNode;
}) => {
	const crosses = useMemo(
		() =>
			placed
				.filter((p) => !p.spot.made)
				.map((p) => crossAt(p.at))
				.join(""),
		[placed],
	);
	const nearest = (event: MouseEvent<SVGSVGElement>): number | undefined => {
		const box = event.currentTarget.getBoundingClientRect();
		const x = VIEW.x + ((event.clientX - box.left) / box.width) * VIEW.w;
		const y = VIEW.y + ((event.clientY - box.top) / box.height) * VIEW.h;
		let best: number | undefined;
		let least = NEAR;
		for (const { i, at } of placed) {
			const far = Math.hypot(at[0] - x, at[1] - y);
			if (far < least) {
				least = far;
				best = i;
			}
		}
		return best;
	};
	return (
		<svg
			viewBox={`${VIEW.x} ${VIEW.y} ${VIEW.w} ${VIEW.h}`}
			className="shot-court"
			style={shown ? { cursor: "pointer" } : undefined}
			onMouseMove={(event) => onPoint(nearest(event))}
			onMouseLeave={() => onPoint(undefined)}
			onClick={(event) => onPick(nearest(event))}
		>
			{children}
			{placed.map((p) => (p.spot.made ? <Made key={p.i} at={p.at} /> : null))}
			{crosses ? <Missed d={crosses} /> : null}
			{shown ? (
				<g className="shot-shown">
					<path
						className={shown.spot.made ? "shot-flight" : "shot-flight-missed"}
						d={pathOf(flightOf(shown.spot))}
					/>
					{shown.spot.made ? (
						<Made at={shown.at} />
					) : (
						<Missed d={crossAt(shown.at)} />
					)}
				</g>
			) : null}
		</svg>
	);
};

// "M. Smith", for the popup.
const shortName = (name: string | undefined) => {
	if (!name) {
		return "";
	}
	const parts = name.split(" ");
	return parts.length > 1
		? `${parts[0]![0]}. ${parts.slice(1).join(" ")}`
		: name;
};

export const ShotChart = ({
	spots,
	teams,
	colors,
	names,
	plays,
	numPeriods = 4,
	clip,
}: {
	spots: ShotSpot[];
	// Box score order (0 home, 1 away), as their colors.
	teams: [any, any];
	colors: [string, string];
	names?: Map<number, string>;
	// The game's lines, for the play each shot was (by its cursor).
	plays?: readonly FeedEntry[];
	numPeriods?: number;
	// The play itself in 3D, for a shot clicked (see HighlightClip).
	clip?: (row: FeedRow) => ReactNode;
}) => {
	// A college game on a college floor.
	const marks = courtMarksFor(schoolSideSid(teams?.[0]) !== undefined);
	// Pointed at, and clicked on (its play shown in the popup, and kept).
	const [at, setAt] = useState<number | undefined>();
	const [pinned, setPinned] = useState<number | undefined>();
	const chartsRef = useRef<HTMLDivElement>(null);
	const { byCursor, byKey } = useMemo(() => {
		const byCursor = new Map<number, FeedEntry>();
		const byKey = new Map<number, FeedEntry>();
		for (const e of plays ?? []) {
			if (e.cursor !== undefined) {
				byCursor.set(e.cursor, e);
			}
			byKey.set(e.key, e);
		}
		return { byCursor, byKey };
	}, [plays]);
	// The line a shot's result was - or, a line or two off (a replay kept
	// from a game staged a little differently), the nearest of his.
	const playOf = (s: ShotSpot): FeedEntry | undefined => {
		const exact = byCursor.get(s.cursor);
		if (exact) {
			return exact;
		}
		for (let k = 1; k <= 4; k++) {
			for (const c of [s.cursor - k, s.cursor + k]) {
				const e = byCursor.get(c);
				if (e && e.pid === s.pid && !e.type?.startsWith("fga")) {
					return e;
				}
			}
		}
		return undefined;
	};
	// The shot's row for its clip: from the attempt to the result.
	const rowOf = (play: FeedEntry): FeedRow | undefined => {
		if (play.cursor === undefined) {
			return undefined;
		}
		let key = play.key;
		for (let k = play.key - 1; k >= play.key - 3; k--) {
			if (byKey.get(k)?.type?.startsWith("fga")) {
				key = k;
				break;
			}
		}
		return { key, cursor: play.cursor } as FeedRow;
	};
	const placed = useMemo(() => {
		const all = spots.map((spot, i) => ({ i, spot, at: shotPoint(spot) }));
		return ([0, 1] as const).map((side) =>
			all.filter((p) => p.spot.side === side),
		);
	}, [spots]);
	if (spots.length === 0) {
		return null;
	}
	// (The court's side 0 is the visitors - box score team 1.)
	const teamOf = (side: 0 | 1) => (side === 0 ? teams[1] : teams[0]);
	const colorOf = (side: 0 | 1) => (side === 0 ? colors[1] : colors[0]);
	const shown = pinned ?? at;
	const tip = shown !== undefined ? spots[shown] : undefined;
	const tipPlay = tip ? playOf(tip) : undefined;
	const tipRow = pinned !== undefined && tipPlay ? rowOf(tipPlay) : undefined;
	return (
		<div className="shot-chart">
			<div className="shot-courts" ref={chartsRef}>
				{([0, 1] as const).map((side) => {
					const team = teamOf(side);
					const mine = placed[side]!;
					const shownHere = mine.find((p) => p.i === shown);
					return (
						<div key={side}>
							<div className="d-flex align-items-center gap-2">
								<TeamLogoInline
									imgURL={team.imgURL}
									imgURLSmall={team.imgURLSmall}
									includePlaceholderIfNoLogo
									size={22}
								/>
								<span className="fw-bold">{team.abbrev}</span>
								<span className="text-body-secondary">
									{mine.filter((p) => p.spot.made).length}-{mine.length}
								</span>
							</div>
							<div
								className="position-relative"
								style={{ "--shot-team": colorOf(side) } as CSSProperties}
							>
								<HalfCourt
									placed={mine}
									shown={shownHere}
									onPoint={setAt}
									onPick={(i) => setPinned((p) => (p === i ? undefined : i))}
								>
									<ShotCourt
										color={colorOf(side)}
										logo={team.imgURL ?? team.imgURLSmall}
										marks={marks}
									/>
								</HalfCourt>
								{tip && shownHere ? (
									<ShotTip
										spot={tip}
										at={shownHere.at}
										play={tipPlay}
										width={
											chartsRef.current?.firstElementChild?.clientWidth ?? 0
										}
										onClose={
											pinned !== undefined
												? () => setPinned(undefined)
												: undefined
										}
										clip={tipRow && clip ? clip(tipRow) : undefined}
										team={team}
										teams={teams}
										names={names}
										numPeriods={numPeriods}
									/>
								) : null}
							</div>
						</div>
					);
				})}
			</div>
			<div className="shot-legend">
				<svg width={12} height={12} viewBox="-1 -1 2 2">
					<circle className="shot-made" r={DOT} />
				</svg>
				Made
				<svg width={12} height={12} viewBox="-1 -1 2 2" className="ms-2">
					<Missed d={crossAt([0, 0])} />
				</svg>
				Missed
			</div>
		</div>
	);
};

// THE PLAY A SHOT WAS, over its dot: who, made or missed and from how far,
// when, and the score after it.
const ShotTip = ({
	spot,
	at,
	play,
	team,
	teams,
	names,
	numPeriods,
	clip,
	width,
	onClose,
}: {
	spot: ShotSpot;
	// Where it is on the chart.
	at: Point;
	play: FeedEntry | undefined;
	team: any;
	teams: [any, any];
	names?: Map<number, string>;
	numPeriods: number;
	clip?: ReactNode;
	// The chart's width (px), to keep a popup with the play in it inside it.
	width: number;
	onClose?: () => void;
}) => {
	const e: any = play?.event;
	const by =
		typeof e?.pidAst === "number"
			? `Assist: ${shortName(names?.get(e.pidAst))}`
			: typeof e?.type === "string" &&
				  e.type.startsWith("blk") &&
				  typeof e.pid === "number"
				? `Blocked by ${shortName(names?.get(e.pid))}`
				: undefined;
	const when = play
		? [play.time, periodLabel(play.period, numPeriods, helpers.ordinal)]
				.filter(Boolean)
				.join(" - ")
		: undefined;
	// (Clear of the edges: off to one side near them, and under the dot up
	// at the top.)
	const left = ((at[0] - VIEW.x) / VIEW.w) * 100;
	const top = ((at[1] - VIEW.y) / VIEW.h) * 100;
	const dx = left < 20 ? "0%" : left > 80 ? "-100%" : "-50%";
	const below = top < 50;
	// With the play in it: as wide as it can be up to a size to watch, kept
	// inside the chart side to side, and down from its top.
	const wide = clip !== undefined && width > 0;
	const w = Math.min(380, width);
	const x = Math.min(Math.max((left / 100) * width - w / 2, 0), width - w);
	return (
		<div
			className={`shot-tip${wide ? " shot-tip-clip" : ""}`}
			style={
				wide
					? {
							left: x,
							width: w,
							// (Up from the top of the chart: too tall to hang off a dot.)
							top: 4,
						}
					: {
							left: `${left}%`,
							top: `${top}%`,
							transform: `translate(${dx}, ${below ? "12px" : "calc(-100% - 12px)"})`,
						}
			}
		>
			{onClose ? (
				<button
					type="button"
					className="btn-close shot-tip-close"
					aria-label="Close"
					onClick={onClose}
				/>
			) : null}
			<div className="d-flex align-items-center gap-2 fw-bold">
				<TeamLogoInline
					imgURL={team?.imgURL}
					imgURLSmall={team?.imgURLSmall}
					includePlaceholderIfNoLogo
					size={18}
				/>
				{names?.get(spot.pid) ?? ""}
			</div>
			<div>
				{spot.made ? "Made" : "Missed"} {spot.three ? "3PT" : "2PT"},{" "}
				{shotFeet(spot)} ft
			</div>
			{by ? <div className="text-body-secondary">{by}</div> : null}
			{when ? <div className="text-body-secondary">{when}</div> : null}
			{play?.pts ? (
				<div className="text-body-secondary">
					{teams[1]?.abbrev} {play.pts[1]} - {play.pts[0]} {teams[0]?.abbrev}
				</div>
			) : null}
			{clip ? (
				<div className="shot-tip-play" ref={intoView}>
					{clip}
				</div>
			) : null}
		</div>
	);
};
