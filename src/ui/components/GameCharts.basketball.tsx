import {
	useEffect,
	useId,
	useRef,
	useState,
	type PointerEvent,
	type ReactNode,
} from "react";
import type {
	BoxScoreFlow,
	LineupLine,
	OnCourt,
} from "../../worker/util/gameTimeline.ts";
import type { Stint } from "../../common/stints.ts";
import type { FloorBox } from "../../worker/util/gameShifts.ts";
import { formatClock } from "../../common/formatClock.ts";
import { groupsOf, MAX_LINEUPS, MIN_LINEUP_SEC } from "../../common/lineups.ts";
import clsx from "clsx";
import { LineupFace, LineupFaces } from "./LineupFaces.tsx";
import { flowChance, GAME_S, HOME_EDGE } from "../views/LiveGame/winProb.ts";
import { helpers } from "../util/helpers.ts";
import { teamsInDisplayOrder } from "../util/boxScoreDisplayOrder.ts";
import type { LiveFlow } from "../util/processLiveGameEvents.basketball.tsx";

// THE GAME OVER TIME, UNDER ITS BOX SCORE: the lead as it went, who was on the
// floor when, and how each five did. Drawn from what the sim logged as it
// played (see worker/util/gameTimeline.ts); games from before that show none
// of it.

type Side = 0 | 1;

const periodLabel = (k: number, numPeriods: number) => {
	if (k >= numPeriods) {
		const ot = k - numPeriods + 1;
		return ot === 1 ? "OT" : `${ot}OT`;
	}
	if (numPeriods === 4) {
		return `Q${k + 1}`;
	}
	if (numPeriods === 2) {
		return `H${k + 1}`;
	}
	return `P${k + 1}`;
};

const periodOf = (t: number, periodEnds: number[]) => {
	const k = periodEnds.findIndex((end) => t < end);
	return k < 0 ? periodEnds.length - 1 : k;
};

// "Q3 5:12": the game clock at a moment of game played.
const clockAt = (t: number, periodEnds: number[], numPeriods: number) => {
	const k = periodOf(t, periodEnds);
	return `${periodLabel(k, numPeriods)} ${formatClock(Math.max(0, periodEnds[k]! - t))}`;
};

const formatMin = (sec: number) => {
	const s = Math.round(sec);
	return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}`;
};

const shortName = (name: string | undefined) => {
	if (!name) {
		return "";
	}
	const i = name.indexOf(" ");
	return i > 0 ? `${name[0]}. ${name.slice(i + 1)}` : name;
};

// Points per 100 possessions.
const rating = (pts: number, poss: number) =>
	poss > 0 ? (100 * pts) / poss : undefined;

const net = (x: OnCourt) => {
	const o = rating(x.pts, x.poss);
	const d = rating(x.ptsOpp, x.possOpp);
	return o === undefined || d === undefined ? undefined : o - d;
};

const fmt = (x: number | undefined, signed = false) =>
	x === undefined ? "—" : signed ? helpers.plusMinus(x, 1) : x.toFixed(1);

// Team colors for the two sides, always: the pair, one of each team's,
// that tells them apart best - each team's main color if those do, a team's
// other one if its main color would be taken for the other team's - never
// one lost on the page (near white) where a team has another.
const hexRgb = (hex: string | undefined) => {
	const six = /^#?([\da-f]{6})$/i.exec(hex ?? "")?.[1];
	const three = /^#?([\da-f]{3})$/i.exec(hex ?? "")?.[1];
	const full =
		six ?? (three ? [...three].map((c) => c + c).join("") : undefined);
	if (!full) {
		return undefined;
	}
	const n = Number.parseInt(full, 16);
	return [(n >> 16) & 255, (n >> 8) & 255, n & 255] as const;
};
const lightness = (rgb: readonly number[]) =>
	(0.2126 * rgb[0]! + 0.7152 * rgb[1]! + 0.0722 * rgb[2]!) / 255;
const distance = (a: readonly number[], b: readonly number[]) =>
	Math.hypot(a[0]! - b[0]!, a[1]! - b[1]!, a[2]! - b[2]!);
// (Only a team with no colors at all.)
const FALLBACK: [string, string] = ["#2c6fbb", "#d9662b"];

export const sideColors = (teams: any[]): [string, string] => {
	const options = (side: Side) =>
		((teams[side]?.colors ?? []) as string[])
			.map((c, i) => ({ c, i, rgb: hexRgb(c) }))
			.filter(
				(
					x,
				): x is {
					c: string;
					i: number;
					rgb: readonly [number, number, number];
				} => x.rgb !== undefined,
			);
	const zero = options(0);
	const one = options(1);
	if (zero.length === 0 || one.length === 0) {
		return [zero[0]?.c ?? FALLBACK[0], one[0]?.c ?? FALLBACK[1]];
	}
	// The worse for a color the further down a team's list it is and the
	// lighter it is (hard to see on the page), and the nearer the two are
	// to each other.
	const cost = (x: { i: number; rgb: readonly number[] }) =>
		x.i * 60 + Math.max(0, lightness(x.rgb) - 0.6) * 1000;
	let best: [string, string] = [zero[0]!.c, one[0]!.c];
	let lowest = Infinity;
	for (const a of zero) {
		for (const b of one) {
			const c =
				cost(a) + cost(b) + Math.max(0, 100 - distance(a.rgb, b.rgb)) * 4;
			if (c < lowest) {
				lowest = c;
				best = [a.c, b.c];
			}
		}
	}
	return best;
};

const useWidth = () => {
	const ref = useRef<HTMLDivElement>(null);
	const [width, setWidth] = useState(0);
	useEffect(() => {
		const el = ref.current;
		if (!el) {
			return;
		}
		const update = () => {
			setWidth(el.clientWidth);
		};
		update();
		const observer = new ResizeObserver(update);
		observer.observe(el);
		return () => {
			observer.disconnect();
		};
	}, []);
	return { ref, width };
};

// The game as it went: up top the score margin, the lead stepping as each
// basket goes in; under it each side's chance of winning from there (see
// LiveGame/winProb.ts) - which moves with the clock as well as the score.
const LeadChart = ({
	charts,
	order,
	abbrevs,
	colors,
	numPeriods,
	expected,
	upTo,
}: {
	charts: Pick<BoxScoreFlow, "scores" | "total" | "periodEnds">;
	order: [Side, Side];
	abbrevs: [string, string];
	colors: [string, string];
	numPeriods: number;
	// How many points team 0 was expected to win by, before the tip.
	expected: number;
	// Live, how far into it the game is (seconds): drawn that far, across
	// the whole of it.
	upTo?: number;
}) => {
	const { ref, width } = useWidth();
	const clipId = useId();
	const [hover, setHover] = useState<number | undefined>();

	const { scores, total, periodEnds } = charts;
	const end = Math.min(total, upTo ?? total);
	const [top, bottom] = order;
	// Up is the team listed first ahead.
	const leadOf = (s: [number, number, number]) => s[1 + top]! - s[1 + bottom]!;
	const maxLead = Math.max(...scores.map((s) => Math.abs(leadOf(s))));
	// A multiple of 4, so the half-way ticks are whole points too.
	const range = Math.max(4, Math.ceil(maxLead / 4) * 4);

	const H1 = 150;
	const GAP = 22;
	const H2 = 96;
	// (Room for "100%" on the win chart's scale.)
	const padL = 40;
	const padR = 8;
	const padT = 8;
	const padB = 20;
	const H = padT + H1 + GAP + H2 + padB;
	const top2 = padT + H1 + GAP;
	const plotW = Math.max(1, width - padL - padR);
	const x = (t: number) => padL + (t / total) * plotW;
	const y = (lead: number) => padT + ((range - lead) / (2 * range)) * H1;
	const y0 = y(0);
	// (The team listed first's chance, 1 at the top.)
	const yW = (p: number) => top2 + (1 - p) * H2;
	const yW0 = yW(0.5);

	// The lead holds until the next score, then steps.
	let line = `M${x(0)},${y0}`;
	let prev = 0;
	for (const s of scores) {
		const lead = leadOf(s);
		line += ` L${x(s[0])},${y(prev)} L${x(s[0])},${y(lead)}`;
		prev = lead;
	}
	line += ` L${x(end)},${y(prev)}`;
	const area = `${line} L${x(end)},${y0} Z`;

	const at = (t: number) => {
		let i = 0;
		while (i + 1 < scores.length && scores[i + 1]![0] <= t) {
			i += 1;
		}
		return scores[i]!;
	};

	// Team 0's chance at t (see LiveGame/winProb.ts), and the chance of the
	// team listed first.
	const chance0 = flowChance(charts, {
		numPeriods,
		spread: expected,
		over: upTo === undefined,
	});
	const chance = (t: number) => {
		const p0 = chance0(t);
		return top === 0 ? p0 : 1 - p0;
	};
	// Every few seconds, and either side of every score.
	const STEP = Math.max(2, total / 600);
	const samples: [number, number][] = [];
	let k = 0;
	for (let t = 0; t <= end; t += STEP) {
		while (k + 1 < scores.length && scores[k + 1]![0] <= t) {
			k += 1;
			const s = scores[k]!;
			if (s[0] > 0) {
				// (Just before it.)
				samples.push([s[0], chance(s[0] - 0.001)]);
			}
			samples.push([s[0], chance(s[0])]);
		}
		samples.push([t, chance(t)]);
	}
	samples.push([end, chance(end)]);
	const wLine = samples
		.map(([t, p], i) => `${i === 0 ? "M" : "L"}${x(t)},${yW(p)}`)
		.join(" ");
	const wArea = `${wLine} L${x(end)},${yW0} L${x(0)},${yW0} Z`;

	const onMove = (event: PointerEvent<SVGSVGElement>) => {
		const rect = event.currentTarget.getBoundingClientRect();
		const px = event.clientX - rect.left;
		const t = ((px - padL) / plotW) * total;
		setHover(Math.min(end, Math.max(0, t)));
	};

	const hovered = hover === undefined ? undefined : at(hover);
	const ticks = [range, range / 2, 0, -range / 2, -range];
	const pct = (p: number) => `${Math.round(100 * p)}%`;

	const panels: {
		key: string;
		d: string;
		fill: string;
		mid: number;
		top: number;
		h: number;
	}[] = [
		{ key: "lead", d: line, fill: area, mid: y0, top: padT, h: H1 },
		{ key: "win", d: wLine, fill: wArea, mid: yW0, top: top2, h: H2 },
	];

	return (
		<div ref={ref} className="position-relative mb-3">
			{width > 0 ? (
				<svg
					width={width}
					height={H}
					role="img"
					aria-label={`Lead and win probability over the game: ${abbrevs[top]} up top, ${abbrevs[bottom]} below`}
					onPointerMove={onMove}
					onPointerDown={onMove}
					onPointerLeave={() => {
						setHover(undefined);
					}}
					style={{ touchAction: "pan-y", display: "block" }}
				>
					<defs>
						{panels.map((panel) => (
							<g key={panel.key}>
								<clipPath id={`${clipId}-${panel.key}-up`}>
									<rect
										x={0}
										y={panel.top}
										width={width}
										height={panel.mid - panel.top}
									/>
								</clipPath>
								<clipPath id={`${clipId}-${panel.key}-down`}>
									<rect
										x={0}
										y={panel.mid}
										width={width}
										height={panel.top + panel.h - panel.mid}
									/>
								</clipPath>
							</g>
						))}
					</defs>
					{ticks.map((tick) => (
						<g key={tick}>
							{tick === 0 ? null : (
								<line
									x1={padL}
									x2={padL + plotW}
									y1={y(tick)}
									y2={y(tick)}
									stroke="var(--bs-border-color)"
									strokeWidth={0.5}
								/>
							)}
							<text
								x={padL - 6}
								y={y(tick)}
								dy="0.32em"
								textAnchor="end"
								fontSize={11}
								fill="var(--bs-secondary-color)"
								style={{ fontVariantNumeric: "tabular-nums" }}
							>
								{Math.abs(tick)}
							</text>
						</g>
					))}
					{[1, 0.75, 0.25, 0].map((p) => (
						<g key={p}>
							<line
								x1={padL}
								x2={padL + plotW}
								y1={yW(p)}
								y2={yW(p)}
								stroke="var(--bs-border-color)"
								strokeWidth={0.5}
							/>
							<text
								x={padL - 6}
								y={yW(p)}
								dy="0.32em"
								textAnchor="end"
								fontSize={11}
								fill="var(--bs-secondary-color)"
								style={{ fontVariantNumeric: "tabular-nums" }}
							>
								{pct(p >= 0.5 ? p : 1 - p)}
							</text>
						</g>
					))}
					{periodEnds
						.slice(0, -1)
						.map((end) =>
							panels.map((panel) => (
								<line
									key={`${end}-${panel.key}`}
									x1={x(end)}
									x2={x(end)}
									y1={panel.top}
									y2={panel.top + panel.h}
									stroke="var(--bs-border-color)"
									strokeWidth={1}
								/>
							)),
						)}
					{periodEnds.map((end, k) => (
						<text
							key={end}
							x={x(((k > 0 ? periodEnds[k - 1]! : 0) + end) / 2)}
							y={H - 5}
							textAnchor="middle"
							fontSize={11}
							fill="var(--bs-secondary-color)"
						>
							{periodLabel(k, numPeriods)}
						</text>
					))}
					{panels.map((panel) =>
						[top, bottom].map((side, i) => (
							<g
								key={`${panel.key}-${side}`}
								clipPath={`url(#${clipId}-${panel.key}-${i === 0 ? "up" : "down"})`}
							>
								<path d={panel.fill} fill={colors[side]} fillOpacity={0.25} />
								<path
									d={panel.d}
									fill="none"
									stroke={colors[side]}
									strokeWidth={2}
									strokeLinejoin="round"
								/>
							</g>
						)),
					)}
					{panels.map((panel) => (
						<line
							key={panel.key}
							x1={padL}
							x2={padL + plotW}
							y1={panel.mid}
							y2={panel.mid}
							stroke="var(--bs-secondary-color)"
							strokeWidth={1}
						/>
					))}
					<text
						x={padL}
						y={top2 - 7}
						fontSize={11}
						fontWeight={600}
						fill="var(--bs-secondary-color)"
					>
						WIN %
					</text>
					{hover === undefined
						? null
						: panels.map((panel) => (
								<line
									key={panel.key}
									x1={x(hover)}
									x2={x(hover)}
									y1={panel.top}
									y2={panel.top + panel.h}
									stroke="var(--bs-body-color)"
									strokeWidth={1}
								/>
							))}
					{hover === undefined || !hovered ? null : (
						<>
							<circle
								cx={x(hover)}
								cy={y(leadOf(hovered))}
								r={3.5}
								fill={colors[leadOf(hovered) >= 0 ? top : bottom]}
								stroke="var(--bs-body-bg)"
								strokeWidth={1.5}
							/>
							<circle
								cx={x(hover)}
								cy={yW(chance(hover))}
								r={3.5}
								fill={colors[chance(hover) >= 0.5 ? top : bottom]}
								stroke="var(--bs-body-bg)"
								strokeWidth={1.5}
							/>
						</>
					)}
				</svg>
			) : (
				<div style={{ height: H }} />
			)}
			<div
				className="position-absolute small text-body-secondary"
				style={{ left: padL + 6, top: padT }}
			>
				<Swatch color={colors[top]} /> {abbrevs[top]}
			</div>
			<div
				className="position-absolute small text-body-secondary"
				style={{ left: padL + 6, top: padT + H1 - 20 }}
			>
				<Swatch color={colors[bottom]} /> {abbrevs[bottom]}
			</div>
			{hover !== undefined && hovered ? (
				<HoverCard
					left={Math.min(Math.max(0, x(hover) + 10), Math.max(0, width - 170))}
					top={padT}
					clock={clockAt(hover, periodEnds, numPeriods)}
					abbrevs={abbrevs}
					colors={colors}
					order={order}
					score={hovered}
					chance={chance(hover)}
				/>
			) : null}
		</div>
	);
};

// A chance to win, as a percent - never 0 or 100 until it is over.
const winPct = (p: number) =>
	p >= 1
		? "100%"
		: p <= 0
			? "0%"
			: p > 0.995
				? ">99%"
				: p < 0.005
					? "<1%"
					: `${Math.round(100 * p)}%`;

// The moment under the pointer: the clock, the score, who leads by how much,
// and each side's chance of winning from there.
const HoverCard = ({
	left,
	top,
	clock,
	abbrevs,
	colors,
	order,
	score,
	chance,
}: {
	left: number;
	top: number;
	clock: string;
	abbrevs: [string, string];
	colors: [string, string];
	order: [Side, Side];
	score: [number, number, number];
	chance: number;
}) => {
	const [a, b] = order;
	const lead = score[1 + a]! - score[1 + b]!;
	return (
		<div
			className="position-absolute bg-body border rounded-2 px-2 py-1 small shadow"
			style={{
				left,
				top,
				minWidth: 150,
				pointerEvents: "none",
				whiteSpace: "nowrap",
				fontVariantNumeric: "tabular-nums",
			}}
		>
			<div className="text-body-secondary mb-1">{clock}</div>
			{([a, b] as const).map((side, i) => (
				<div key={side} className="d-flex align-items-center gap-2">
					<Swatch color={colors[side]} />
					<span className="fw-semibold">{abbrevs[side]}</span>
					<span className="ms-auto">{score[1 + side]}</span>
					<span
						className="text-body-secondary"
						style={{ width: 36, textAlign: "right" }}
					>
						{winPct(i === 0 ? chance : 1 - chance)}
					</span>
				</div>
			))}
			<div className="text-body-secondary mt-1">
				{lead === 0
					? "Tied"
					: `${abbrevs[lead > 0 ? a : b]} by ${Math.abs(lead)}`}
			</div>
		</div>
	);
};

const Swatch = ({ color }: { color: string }) => (
	<span
		className="d-inline-block rounded-1 align-middle"
		style={{ width: 10, height: 10, backgroundColor: color }}
	/>
);

const PeriodScale = ({
	total,
	periodEnds,
	numPeriods,
}: {
	total: number;
	periodEnds: number[];
	numPeriods: number;
}) => (
	<svg width="100%" height={14} style={{ display: "block" }}>
		{periodEnds.map((end, k) => (
			<text
				key={end}
				x={`${(100 * ((k > 0 ? periodEnds[k - 1]! : 0) + end)) / 2 / total}%`}
				y={11}
				textAnchor="middle"
				fontSize={11}
				fill="var(--bs-secondary-color)"
			>
				{periodLabel(k, numPeriods)}
			</text>
		))}
	</svg>
);

const StintBar = ({
	stint,
	total,
	periodEnds,
	numPeriods,
	color,
}: {
	stint: Stint | undefined;
	total: number;
	periodEnds: number[];
	numPeriods: number;
	color: string;
}) => (
	<svg width="100%" height={14} style={{ display: "block" }}>
		<rect x={0} y={6} width="100%" height={2} fill="var(--bs-border-color)" />
		{periodEnds.slice(0, -1).map((end) => (
			<line
				key={end}
				x1={`${(100 * end) / total}%`}
				x2={`${(100 * end) / total}%`}
				y1={0}
				y2={14}
				stroke="var(--bs-border-color)"
				strokeWidth={1}
			/>
		))}
		{stint?.spans.map(([a, b]) => (
			<rect
				key={a}
				x={`${(100 * a) / total}%`}
				y={2}
				width={`${(100 * (b - a)) / total}%`}
				height={10}
				rx={2}
				fill={color}
			>
				<title>
					{clockAt(a, periodEnds, numPeriods)} –{" "}
					{clockAt(Math.max(a, b - 0.001), periodEnds, numPeriods)}
				</title>
			</rect>
		))}
	</svg>
);

const RotationTable = ({
	t,
	side,
	charts,
	color,
	numPeriods,
}: {
	t: any;
	side: Side;
	charts: BoxScoreFlow;
	color: string;
	numPeriods: number;
}) => {
	const stints = new Map(charts.rotation[side].map((s) => [s.pid, s]));
	const players = (t.players as any[]).filter((p) => stints.has(p.pid));
	const onCourt = charts.onCourt?.[side];
	const offOf = (on: OnCourt | undefined): OnCourt | undefined => {
		if (!onCourt || !on) {
			return undefined;
		}
		const team = onCourt.team;
		return {
			sec: team.sec - on.sec,
			poss: team.poss - on.poss,
			possOpp: team.possOpp - on.possOpp,
			pts: team.pts - on.pts,
			ptsOpp: team.ptsOpp - on.ptsOpp,
		};
	};
	// Too little of the game without him to say anything about it.
	const MIN_OFF_POSS = 10;

	return (
		<div className="table-responsive mb-3">
			<table className="table table-sm table-borderless mb-0 align-middle">
				<thead>
					<tr>
						<th>{t.abbrev}</th>
						<th style={{ width: "100%", minWidth: 140 }}>
							<PeriodScale
								total={charts.total}
								periodEnds={charts.periodEnds}
								numPeriods={numPeriods}
							/>
						</th>
						<th className="text-end">MIN</th>
						{onCourt ? (
							<>
								<th
									className="text-end"
									title="Net rating with him on the floor"
								>
									ON
								</th>
								<th
									className="text-end"
									title="Net rating with him off the floor"
								>
									OFF
								</th>
							</>
						) : null}
					</tr>
				</thead>
				<tbody style={{ fontVariantNumeric: "tabular-nums" }}>
					{players.map((p) => {
						const stint = stints.get(p.pid);
						const on = onCourt?.byPid[p.pid];
						const off = offOf(on);
						const sec = (stint?.spans ?? []).reduce(
							(sum, [a, b]) => sum + b - a,
							0,
						);
						return (
							<tr key={p.pid}>
								<td className="text-nowrap">{shortName(p.name)}</td>
								<td>
									<StintBar
										stint={stint}
										total={charts.total}
										periodEnds={charts.periodEnds}
										numPeriods={numPeriods}
										color={color}
									/>
								</td>
								<td className="text-end">{formatMin(sec)}</td>
								{onCourt ? (
									<>
										<td className="text-end">
											{fmt(on ? net(on) : undefined, true)}
										</td>
										<td className="text-end">
											{fmt(
												off && off.poss + off.possOpp >= 2 * MIN_OFF_POSS
													? net(off)
													: undefined,
												true,
											)}
										</td>
									</>
								) : null}
							</tr>
						);
					})}
				</tbody>
			</table>
		</div>
	);
};

// Each five: its faces, minutes and possessions, and how it scored and
// defended per 100 possessions.
const LineupTable = ({
	t,
	season,
	lines,
	pics,
}: {
	t: any;
	season: number | undefined;
	lines: LineupLine[];
	pics: BoxScoreFlow["pics"];
}) => {
	const shown = lines
		.filter((line) => line.sec >= MIN_LINEUP_SEC)
		.slice(0, MAX_LINEUPS);
	if (shown.length === 0) {
		return null;
	}
	return (
		<div className="table-responsive">
			<table className="table table-striped table-borderless table-sm mb-0 align-middle">
				<thead>
					<tr>
						<th>{t.region ?? t.abbrev}</th>
						<th className="text-end">MIN</th>
						<th className="text-end">POSS</th>
						<th className="text-end" title="Points scored per 100 possessions">
							ORTG
						</th>
						<th className="text-end" title="Points allowed per 100 possessions">
							DRTG
						</th>
						<th className="text-end">NRTG</th>
					</tr>
				</thead>
				<tbody style={{ fontVariantNumeric: "tabular-nums" }}>
					{shown.map((line) => {
						const nrtg = net(line);
						return (
							<tr key={line.pids.join(",")}>
								<td>
									<LineupFaces
										pids={line.pids}
										pics={pics}
										colors={t.colors}
										jersey={t.jersey}
										season={season}
										tid={t.tid}
										scale={0.62}
										slot={52}
									/>
								</td>
								<td className="text-end">{formatMin(line.sec)}</td>
								<td className="text-end">{line.poss}</td>
								<td className="text-end">{fmt(rating(line.pts, line.poss))}</td>
								<td className="text-end">
									{fmt(rating(line.ptsOpp, line.possOpp))}
								</td>
								<td
									className={clsx(
										"text-end fw-bold",
										nrtg === undefined
											? undefined
											: nrtg > 0
												? "text-success"
												: nrtg < 0
													? "text-danger"
													: undefined,
									)}
								>
									{fmt(nrtg, true)}
								</td>
							</tr>
						);
					})}
				</tbody>
			</table>
		</div>
	);
};

const Section = ({
	title,
	control,
	children,
	hideTitle,
}: {
	title: string;
	control?: ReactNode;
	children: ReactNode;
	// Its title is on the card it sits in (the live gamecast).
	hideTitle?: boolean;
}) => (
	<div className={hideTitle ? undefined : "mb-3"}>
		{hideTitle && !control ? null : (
			<div className="d-flex flex-wrap align-items-center column-gap-3 row-gap-1 mb-2">
				{hideTitle ? null : <h2 className="mb-0">{title}</h2>}
				{control}
			</div>
		)}
		{children}
	</div>
);

const Switch = <T extends string | number>({
	options,
	value,
	onChange,
}: {
	options: [T, string][];
	value: T;
	onChange: (value: T) => void;
}) => (
	<div className="btn-group btn-group-sm" role="group">
		{options.map(([option, label]) => (
			<button
				key={option}
				type="button"
				className={`btn ${option === value ? "btn-secondary" : "btn-light-bordered"}`}
				onClick={() => {
					onChange(option);
				}}
			>
				{label}
			</button>
		))}
	</div>
);

// Live, the game so far (see LiveFlow): the scores to now, across the whole
// of regulation - the periods still to come where they will end.
export const liveLead = (boxScore: any, numPeriods: number) => {
	// (Before the tip: the clock it will start from.)
	const [m, sec] = String(boxScore.time ?? "").split(":");
	const f: LiveFlow = boxScore.liveFlow ?? {
		scores: [[0, 0, 0]],
		ends: [],
		start: 0,
		now: 0,
		len: 60 * Number(m) + Number(sec),
	};
	const len = f.ends[0] ?? f.len;
	if (len === undefined || !Number.isFinite(len) || len <= 0) {
		return undefined;
	}
	const periodEnds = [...f.ends];
	let end = f.start + (f.len ?? len);
	periodEnds.push(end);
	while (periodEnds.length < numPeriods) {
		end += len;
		periodEnds.push(end);
	}
	return {
		charts: { scores: f.scores, periodEnds, total: periodEnds.at(-1)! },
		upTo: f.now,
	};
};

export const GameCharts = ({
	boxScore,
	live,
	hideTitle,
	leadOnly,
	restOnly,
}: {
	boxScore: any;
	live?: boolean;
	hideTitle?: boolean;
	// Just the game flow, not the rotations, lineups and on/off under it.
	leadOnly?: boolean;
	// Or just those, not the game flow (shown some other way - see the
	// gamecast's FlowCharts).
	restOnly?: boolean;
}) => {
	const numPeriods = boxScore.numPeriods ?? 4;
	const now = live ? liveLead(boxScore, numPeriods) : undefined;
	const charts: BoxScoreFlow | undefined = live ? undefined : boxScore.charts;
	const lead = now?.charts ?? charts;
	if (!lead) {
		return null;
	}
	const order = teamsInDisplayOrder<Side>([0, 1]);
	const teams = boxScore.teams as [any, any];
	const abbrevs: [string, string] = [teams[0].abbrev, teams[1].abbrev];
	const colors = sideColors(teams);
	const lineups = charts?.lineups;

	return (
		<>
			{restOnly ? null : (
				<Section title="Game Flow" hideTitle={hideTitle}>
					<LeadChart
						charts={lead}
						order={order}
						abbrevs={abbrevs}
						colors={colors}
						numPeriods={numPeriods}
						expected={
							typeof boxScore.spread === "number" &&
							Number.isFinite(boxScore.spread)
								? boxScore.spread
								: boxScore.neutralSite
									? 0
									: (HOME_EDGE *
											(lead.periodEnds[numPeriods - 1] ?? lead.total)) /
										GAME_S
						}
						{...(now ? { upTo: now.upTo } : {})}
					/>
				</Section>
			)}
			{charts && !leadOnly ? (
				<GameFlowRest
					season={boxScore.season}
					charts={charts}
					teams={teams}
					order={order}
					colors={colors}
					numPeriods={numPeriods}
					lineups={lineups}
				/>
			) : null}
		</>
	);
};

// A stretch of the game from one team's side: its minutes, possessions and
// points, and its box score and the other team's (when the game kept them).
type Stretch = OnCourt & { min: number; us?: FloorBox; them?: FloorBox };

const minus = (a: FloorBox, b: FloorBox) =>
	Object.fromEntries(
		Object.entries(a).map(([k, v]) => [k, v - b[k as keyof FloorBox]]),
	) as FloorBox;

const share = (num: number, den: number) =>
	den > 0 ? (100 * num) / den : undefined;

// Each row: how to read it off a stretch, how to show it, and which way is
// good for the team.
type Row = {
	label: string;
	get: (x: Stretch) => number | undefined;
	kind: "count" | "signed" | "rating" | "net" | "pct";
	good: 1 | -1 | 0;
	box?: true;
};

const ROWS: Row[] = [
	{ label: "MIN", get: (x) => x.min, kind: "count", good: 0 },
	{ label: "POSS", get: (x) => x.poss, kind: "count", good: 0 },
	{ label: "+/-", get: (x) => x.pts - x.ptsOpp, kind: "signed", good: 1 },
	{ label: "ORTG", get: (x) => rating(x.pts, x.poss), kind: "rating", good: 1 },
	{
		label: "DRTG",
		get: (x) => rating(x.ptsOpp, x.possOpp),
		kind: "rating",
		good: -1,
	},
	{ label: "NRTG", get: net, kind: "net", good: 1 },
	{
		label: "eFG%",
		get: ({ us }) => us && share(us.fg + 0.5 * us.tp, us.fga),
		kind: "pct",
		good: 1,
		box: true,
	},
	{
		label: "OREB%",
		get: ({ us, them }) => us && them && share(us.orb, us.orb + them.drb),
		kind: "pct",
		good: 1,
		box: true,
	},
	{
		label: "DREB%",
		get: ({ us, them }) => us && them && share(us.drb, us.drb + them.orb),
		kind: "pct",
		good: 1,
		box: true,
	},
	{
		label: "REB%",
		get: ({ us, them }) =>
			us &&
			them &&
			share(us.orb + us.drb, us.orb + us.drb + them.orb + them.drb),
		kind: "pct",
		good: 1,
		box: true,
	},
	{
		label: "AST%",
		get: ({ us }) => us && share(us.ast, us.fg),
		kind: "pct",
		good: 1,
		box: true,
	},
	{
		label: "BLK%",
		get: ({ us, them }) => us && them && share(us.blk, them.fga - them.tpa),
		kind: "pct",
		good: 1,
		box: true,
	},
	{
		label: "STL%",
		get: (x) => x.us && share(x.us.stl, x.possOpp),
		kind: "pct",
		good: 1,
		box: true,
	},
	{
		label: "TOV%",
		get: ({ us }) => us && share(us.tov, us.fga + 0.44 * us.fta + us.tov),
		kind: "pct",
		good: -1,
		box: true,
	},
];

const show = (x: number | undefined, kind: Row["kind"], diff = false) => {
	if (x === undefined) {
		return "—";
	}
	if (kind === "count") {
		return diff ? "—" : String(Math.round(x));
	}
	if (kind === "signed") {
		return helpers.plusMinus(x, 0);
	}
	// (No "-0.0".)
	const y = Math.abs(x) < 0.05 ? 0 : x;
	const text = diff || kind === "net" ? helpers.plusMinus(y, 1) : y.toFixed(1);
	return kind === "pct" ? `${text}%` : text;
};

// The other team's side of the same stretch.
const flip = (x: Stretch): Stretch => ({
	...x,
	poss: x.possOpp,
	possOpp: x.poss,
	pts: x.ptsOpp,
	ptsOpp: x.pts,
	us: x.them,
	them: x.us,
});

// One team's: pick a man, see his team (or the other one) with him on the
// floor and off it.
const OnOffTable = ({
	t,
	season,
	side,
	charts,
	theirs,
}: {
	t: any;
	season: number | undefined;
	side: Side;
	charts: BoxScoreFlow;
	theirs: boolean;
}) => {
	const onCourt = charts.onCourt![side];
	const boxes = charts.floorBox?.[side];
	const players = (t.players as any[]).filter(
		(p) => onCourt.byPid[p.pid] !== undefined,
	);
	const [picked, setPicked] = useState<number | undefined>(undefined);
	const p = players.find((p) => p.pid === picked) ?? players[0];
	if (!p) {
		return null;
	}

	const gameMin = charts.total / 60;
	const min = Math.min(gameMin, p.min ?? 0);
	const team = onCourt.team;
	const onFloor = onCourt.byPid[p.pid]!;
	const usOn = boxes ? boxes.byPid[p.pid]?.[0] : undefined;
	const themOn = boxes ? boxes.byPid[p.pid]?.[1] : undefined;
	// (Nothing of the box score while he was out there: a box of zeros.)
	const nothing = boxes && minus(boxes.team[0], boxes.team[0]);
	const on: Stretch = {
		...onFloor,
		min,
		us: usOn ?? nothing,
		them: themOn ?? nothing,
	};
	const off: Stretch = {
		sec: team.sec - onFloor.sec,
		poss: team.poss - onFloor.poss,
		possOpp: team.possOpp - onFloor.possOpp,
		pts: team.pts - onFloor.pts,
		ptsOpp: team.ptsOpp - onFloor.ptsOpp,
		min: gameMin - min,
		us: boxes && on.us && minus(boxes.team[0], on.us),
		them: boxes && on.them && minus(boxes.team[1], on.them),
	};
	const [a, b] = theirs ? [flip(on), flip(off)] : [on, off];
	const rows = ROWS.filter((row) => !row.box || boxes);

	return (
		<>
			<select
				className="form-select form-select-sm w-auto mb-2"
				value={p.pid}
				onChange={(event) => {
					setPicked(Number(event.target.value));
				}}
			>
				{players.map((p) => (
					<option key={p.pid} value={p.pid}>
						{p.name}
					</option>
				))}
			</select>
			<div className="table-responsive">
				<table className="table table-striped table-borderless table-sm mb-0 align-middle">
					<thead>
						<tr>
							<th className="text-end align-bottom">{t.abbrev}</th>
							{(["ON", "OFF"] as const).map((label) => (
								<th key={label} className="text-end">
									<div className="d-inline-block">
										<LineupFace
											pid={p.pid}
											pic={charts.pics?.[p.pid]}
											colors={t.colors}
											jersey={t.jersey}
											season={season}
											tid={t.tid}
											scale={0.55}
											label={label}
											dim={label === "OFF"}
										/>
									</div>
								</th>
							))}
							<th className="text-end align-bottom">DIFF</th>
						</tr>
					</thead>
					<tbody style={{ fontVariantNumeric: "tabular-nums" }}>
						{rows.map((row) => {
							const x = row.get(a);
							const y = row.get(b);
							const diff =
								row.good === 0 || x === undefined || y === undefined
									? undefined
									: x - y;
							// Good or bad for his team, whichever side is shown.
							const sign =
								diff === undefined
									? 0
									: Math.sign(diff) * row.good * (theirs ? -1 : 1);
							return (
								<tr key={row.label}>
									<th className="text-end text-body-secondary fw-semibold">
										{row.label}
									</th>
									<td className="text-end">{show(x, row.kind)}</td>
									<td className="text-end">{show(y, row.kind)}</td>
									<td
										className={clsx(
											"text-end fw-bold",
											sign > 0
												? "text-success"
												: sign < 0
													? "text-danger"
													: undefined,
										)}
									>
										{row.good === 0 ? "—" : show(diff, row.kind, true)}
									</td>
								</tr>
							);
						})}
					</tbody>
				</table>
			</div>
		</>
	);
};

const OnOff = ({
	season,
	charts,
	teams,
	order,
}: {
	season: number | undefined;
	charts: BoxScoreFlow;
	teams: [any, any];
	order: [Side, Side];
}) => {
	const [theirs, setTheirs] = useState(false);
	return (
		<Section
			title="On/Off"
			control={
				<Switch
					options={[
						["own", "Own Team"],
						["opp", "Opposing Team"],
					]}
					value={theirs ? "opp" : "own"}
					onChange={(value) => {
						setTheirs(value === "opp");
					}}
				/>
			}
		>
			<div className="row g-3">
				{order.map((side) => (
					<div key={side} className="col-xl-6">
						<OnOffTable
							season={season}
							t={teams[side]}
							side={side}
							charts={charts}
							theirs={theirs}
						/>
					</div>
				))}
			</div>
		</Section>
	);
};

// Who was on the floor when, and how each five did: once it is over.
const GameFlowRest = ({
	season,
	charts,
	teams,
	order,
	colors,
	numPeriods,
	lineups,
}: {
	season: number | undefined;
	charts: BoxScoreFlow;
	teams: [any, any];
	order: [Side, Side];
	colors: [string, string];
	numPeriods: number;
	lineups: BoxScoreFlow["lineups"];
}) => {
	// Fives, or the fours, threes or pairs inside them.
	const size = lineups?.[0][0]?.pids.length ?? 0;
	const [n, setN] = useState(size);
	const groups = lineups?.map((lines) =>
		n < size ? groupsOf(lines, n) : lines,
	);
	const sizes: [number, string][] = [];
	for (let k = size; k >= 2; k--) {
		sizes.push([k, `${k}-man`]);
	}

	return (
		<>
			<Section title="Rotations">
				{order.map((side) => (
					<RotationTable
						key={side}
						t={teams[side]}
						side={side}
						charts={charts}
						color={colors[side]}
						numPeriods={numPeriods}
					/>
				))}
			</Section>
			{lineups &&
			groups &&
			lineups.some((lines) => lines.some((l) => l.sec >= MIN_LINEUP_SEC)) ? (
				<Section
					title="Lineups"
					control={
						sizes.length > 1 ? (
							<Switch options={sizes} value={n} onChange={setN} />
						) : null
					}
				>
					<div className="row g-3">
						{order.map((side) => (
							<div key={side} className="col-xl-6">
								<LineupTable
									season={season}
									t={teams[side]}
									lines={groups[side]!}
									pics={charts.pics}
								/>
							</div>
						))}
					</div>
				</Section>
			) : null}
			{charts.onCourt ? (
				<OnOff season={season} charts={charts} teams={teams} order={order} />
			) : null}
		</>
	);
};
