import type {
	HubRace,
	HubShot,
} from "../../../worker/views/dailyScheduleHub.ts";
import { cornerLength, courtMarksFor } from "../../../common/courtMarks.ts";
import clsx from "clsx";
import { useState } from "react";
import { bannerColors, useAllTeamColors } from "../TeamBanner.tsx";
import { useHubTeam } from "./hubTeams.ts";

// THE FRONT PAGE'S CHARTS: a man's shots on a half court, and
// places over the season as lines.

const RIM = 5.25;
// The half court shown: the baseline out this far, the rest of the floor's
// shots (heaves) drawn at its edge.
const DEPTH = 31;

export const ShotChart = ({
	shots,
	color,
	college,
}: {
	shots: HubShot[];
	color: string;
	college?: boolean;
}) => {
	const m = courtMarksFor(college);
	const cx = 25;
	const cornerY = cornerLength(m, RIM);
	const arcLeft = cx - m.corner;
	const arcRight = cx + m.corner;
	return (
		<svg
			className="fp-shots"
			viewBox={`-0.5 -0.5 51 ${DEPTH + 1}`}
			aria-label={`${shots.filter((s) => s.made).length} of ${shots.length} shots made`}
		>
			<g className="fp-shots-lines">
				<rect x={0} y={0} width={50} height={DEPTH} />
				<rect x={cx - m.laneHalf} y={0} width={m.laneHalf * 2} height={19} />
				<path d={`M${cx - 6},19 A6,6 0 0 0 ${cx + 6},19`} />
				<path
					d={`M${arcLeft},0 L${arcLeft},${cornerY} A${m.arc},${m.arc} 0 0 0 ${arcRight},${cornerY} L${arcRight},0`}
				/>
				<line x1={cx - 3} x2={cx + 3} y1={4} y2={4} />
				<circle cx={cx} cy={RIM} r={0.75} />
			</g>
			{shots
				.filter((s) => !s.made)
				.map((s, i) => {
					const x = s.a;
					const y = Math.min(DEPTH - 0.8, s.d);
					return (
						<g key={`m${i}`} className="fp-shot-miss">
							<line x1={x - 0.8} x2={x + 0.8} y1={y - 0.8} y2={y + 0.8} />
							<line x1={x - 0.8} x2={x + 0.8} y1={y + 0.8} y2={y - 0.8} />
						</g>
					);
				})}
			{shots
				.filter((s) => s.made)
				.map((s, i) => (
					<circle
						key={`h${i}`}
						className="fp-shot-make"
						cx={s.a}
						cy={Math.min(DEPTH - 1.2, s.d)}
						r={1.2}
						fill={color}
					/>
				))}
		</svg>
	);
};

const MAX_POINTS = 24;
const MONTHS = [
	"Jan",
	"Feb",
	"Mar",
	"Apr",
	"May",
	"Jun",
	"Jul",
	"Aug",
	"Sep",
	"Oct",
	"Nov",
	"Dec",
];

// THE RACE FOR A CONFERENCE: every team's place over the season, each its own
// color and logo at its place tonight, the user's teams' lines bold. Point at
// a team's line or logo (tap, on a phone) to pick it out.
export const RaceChart = ({
	race,
	userTids,
	cuts,
}: {
	race: HubRace[string];
	userTids: number[];
	cuts?: number[];
}) => {
	const all = useAllTeamColors();
	const teamOf = useHubTeam();
	const [hover, setHover] = useState<number | undefined>();
	const [picked, setPicked] = useState<number | undefined>();
	const n = race.teams.length;
	// (A night every few, tonight's always, so a whole season still reads as
	// lanes rather than a scribble.)
	const every = Math.max(1, Math.ceil((race.days.length - 1) / MAX_POINTS));
	const kept = race.days
		.map((_, i) => i)
		.filter((i) => (race.days.length - 1 - i) % every === 0);
	const points = kept.length;
	if (points < 2 || n === 0) {
		return null;
	}
	const dates = race.dates ? kept.map((i) => race.dates![i]!) : undefined;
	const ranksOf = (t: { ranks: number[] }) => kept.map((i) => t.ranks[i]!);
	const W = 300;
	const ROW = 10;
	const padT = 7;
	const padB = dates ? 16 : 7;
	const padR = 19;
	const H = padT + (n - 1) * ROW + padB;
	const x = (i: number) => (i / (points - 1)) * (W - padR - 2);
	const y = (r: number) => padT + (Math.min(Math.max(r, 1), n) - 1) * ROW;
	// (Each night to the next as an S, so the lines read as lanes.)
	const path = (ranks: number[]) => {
		let d = `M${x(0).toFixed(1)},${y(ranks[0]!).toFixed(1)}`;
		for (let i = 1; i < ranks.length; i++) {
			const x0 = x(i - 1);
			const x1 = x(i);
			const mid = (x0 + x1) / 2;
			d += `C${mid.toFixed(1)},${y(ranks[i - 1]!).toFixed(1)} ${mid.toFixed(1)},${y(ranks[i]!).toFixed(1)} ${x1.toFixed(1)},${y(ranks[i]!).toFixed(1)}`;
		}
		return d;
	};
	const active = hover ?? picked;
	const bold = (tid: number) =>
		active !== undefined ? tid === active : userTids.includes(tid);
	const teams = [...race.teams].sort(
		(a, b) => Number(bold(a.tid)) - Number(bold(b.tid)),
	);
	// The months along the bottom, where each starts.
	const months: { i: number; label: string }[] = [];
	if (dates) {
		let last = "";
		for (const [i, date] of dates.entries()) {
			const m = date.slice(0, 7);
			if (m !== last) {
				last = m;
				const at = months.at(-1);
				if (!at || x(i) - x(at.i) >= 22) {
					months.push({ i, label: MONTHS[Number(date.slice(5, 7)) - 1]! });
				}
			}
		}
	}
	return (
		<svg
			className={clsx("fp-race", { "fp-race-active": active !== undefined })}
			viewBox={`0 0 ${W} ${H}`}
			onPointerLeave={() => setHover(undefined)}
		>
			{cuts?.map((c) =>
				c < n ? (
					<line
						key={c}
						className="fp-race-cut"
						x1={0}
						x2={W - padR}
						y1={(y(c) + y(c + 1)) / 2}
						y2={(y(c) + y(c + 1)) / 2}
					/>
				) : null,
			)}
			{months.map((m) => (
				<text
					key={m.i}
					className="fp-race-month"
					x={x(m.i)}
					y={H - 3}
					textAnchor={m.i === 0 ? "start" : "middle"}
				>
					{m.label}
				</text>
			))}
			{teams.map((t) => {
				const team = teamOf(t.tid);
				const color = bannerColors(all?.[t.tid] ?? team?.colors).bg;
				const last = t.ranks.at(-1) ?? n;
				const logo = team?.imgURLSmall ?? team?.imgURL;
				const d = path(ranksOf(t));
				return (
					<g
						key={t.tid}
						className={clsx("fp-race-team", { "fp-race-bold": bold(t.tid) })}
						onPointerEnter={(e) => {
							if (e.pointerType === "mouse") {
								setHover(t.tid);
							}
						}}
						onClick={() => setPicked(picked === t.tid ? undefined : t.tid)}
					>
						<title>{team ? `${team.region} ${team.name}` : ""}</title>
						<path className="fp-race-line" d={d} stroke={color} />
						<path className="fp-race-hit" d={d} />
						{logo ? (
							<image
								className="fp-race-logo"
								href={logo}
								x={W - padR + 5}
								y={y(last) - ROW / 2}
								width={ROW}
								height={ROW}
							/>
						) : (
							<circle cx={W - padR + 10} cy={y(last)} r={3} fill={color} />
						)}
					</g>
				);
			})}
		</svg>
	);
};

// A man's place in an award race a night at a time (1 at the top; off the
// list, below the last place shown).
export const PlaceSpark = ({
	ranks,
	n,
	color,
}: {
	ranks: number[];
	n: number;
	color: string;
}) => {
	const W = 48;
	const H = 18;
	if (ranks.length < 2) {
		return null;
	}
	const x = (i: number) => 1 + (i / (ranks.length - 1)) * (W - 4);
	const y = (r: number) =>
		2 + ((Math.min(r === 0 ? n + 1 : r, n + 1) - 1) / n) * (H - 4);
	const d = ranks
		.map(
			(r, i) => `${i === 0 ? "M" : "L"}${x(i).toFixed(1)},${y(r).toFixed(1)}`,
		)
		.join("");
	const last = ranks.at(-1)!;
	return (
		<svg className="fp-spark" viewBox={`0 0 ${W} ${H}`} aria-hidden>
			<path d={d} stroke={color} />
			<circle cx={x(ranks.length - 1)} cy={y(last)} r={2} fill={color} />
		</svg>
	);
};
