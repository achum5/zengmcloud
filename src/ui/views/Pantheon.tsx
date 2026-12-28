import clsx from "clsx";
import { Fragment, useLayoutEffect, type CSSProperties } from "react";
import type { View } from "../../common/types.ts";
import { PlayerPicture } from "../components/PlayerPicture.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import { usePlayerFace } from "../util/playerFaces.ts";

// The league's best players ever, as a pyramid (worker/util/pantheon.ts), and
// for each of them what his place on it comes from.

type Props = View<"pantheon">;
type Level = Props["levels"][number];
// A player with no picture.
const Nobody = () => (
	<svg viewBox="0 0 400 600" fill="currentColor" aria-hidden="true">
		<path d="M200 90c-85 0-125 70-125 165 0 100 50 185 125 185s125-85 125-185c0-95-40-165-125-165zM60 600c0-90 60-130 140-130s140 40 140 130z" />
	</svg>
);

const Face = ({ pid, season }: { pid: number; season: number }) => {
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(pid, season, lid);
	if (face === undefined) {
		return null;
	}
	if (!face?.face && !face?.imgURL) {
		return <Nobody />;
	}
	return (
		<PlayerPicture
			face={face.face}
			imgURL={face.imgURL}
			colors={face.colors}
			jersey={face.jersey}
			season={face.season}
			tid={face.tid}
			lazy
		/>
	);
};

// How each level is drawn, the top one first: how big its faces are, how many
// players it has room for across, and how wide each one's place is (narrow:
// next to the bottom level's; wide: in pixels). Every level is wider than the
// one above it however few are on it, so it's a pyramid in any league.
const LEVELS = [
	{ scale: 1.3, narrow: [5, 0.98], wide: [5, 86] },
	{ scale: 1.2, narrow: [6, 0.95], wide: [6, 86] },
	{ scale: 1.08, narrow: [7, 0.91], wide: [10, 68] },
	{ scale: 1, narrow: [8, 0.84], wide: [12, 66] },
	{ scale: 0.96, narrow: [7, 1], wide: [14, 64] },
] as const;

// The top level's rows, by how many are on it: it comes to a point.
const TOP_ROWS = [
	[],
	[1],
	[2],
	[1, 2],
	[1, 3],
	[2, 3],
	[1, 2, 3],
	[1, 2, 4],
	[1, 3, 4],
	[1, 3, 5],
	[1, 2, 3, 4],
	[1, 2, 3, 5],
	[1, 2, 4, 5],
];

// As few rows as fit them, as even as they go, the longer ones below.
const evenRows = (count: number, across: number) => {
	const rows = Math.ceil(count / across);
	return Array.from({ length: rows }, (_, i) => Math.floor((count + i) / rows));
};

const rowsOf = (level: Level, index: number, layout: "narrow" | "wide") =>
	(index === 0 ? TOP_ROWS[level.players.length] : undefined) ??
	evenRows(level.players.length, LEVELS[index]![layout][0]);

// The players a row ends after.
const rowEnds = (rows: number[]) => {
	let end = 0;
	return new Set(rows.slice(0, -1).map((length) => (end += length)));
};

const LevelBlock = ({
	level,
	index,
	season,
}: {
	level: Level;
	index: number;
	season: Props["season"];
}) => {
	const { scale, narrow, wide } = LEVELS[index]!;
	const narrowEnds = rowEnds(rowsOf(level, index, "narrow"));
	const wideEnds = rowEnds(rowsOf(level, index, "wide"));

	return (
		<section
			className="pantheon-level"
			style={
				{
					"--pantheon-scale": scale,
					"--pantheon-narrow-across": narrow[0],
					"--pantheon-narrow-seat": narrow[1],
					"--pantheon-wide-across": wide[0],
					"--pantheon-wide-seat": `${wide[1]}px`,
				} as CSSProperties
			}
		>
			<div className="pantheon-level-head">
				<b>{level.name}</b>
				<span title={`${level.points} points or more`}>{level.points}+</span>
			</div>
			<div className="pantheon-seats">
				{level.players.map((p, i) => (
					<Fragment key={p.pid}>
						<a
							className={clsx("pantheon-seat", {
								"pantheon-active": p.active,
							})}
							href={helpers.leagueUrl(["player", p.pid, "pantheon", season])}
							// (His page opens at its Pantheon section.)
							data-no-scroll-reset
						>
							<div className="pantheon-face">
								<Face pid={p.pid} season={p.faceSeason} />
							</div>
							<div className="pantheon-name">{p.name}</div>
							<div className="pantheon-rank">{p.rank}</div>
						</a>
						{narrowEnds.has(i + 1) ? (
							<div className="pantheon-break pantheon-break-narrow" />
						) : null}
						{wideEnds.has(i + 1) ? (
							<div className="pantheon-break pantheon-break-wide" />
						) : null}
					</Fragment>
				))}
			</div>
		</section>
	);
};

// Where each season's pyramid was left, for coming back to it. (Opened with a
// link rather than Back, the page goes to its top after this.)
const leftAt = new Map<Props["season"], number>();

const Pantheon = ({ levels, season, seasons }: Props) => {
	useLayoutEffect(() => {
		const y = leftAt.get(season);
		if (y !== undefined) {
			window.scrollTo(window.scrollX, y);
		}
		const remember = () => {
			leftAt.set(season, window.scrollY);
		};
		window.addEventListener("scroll", remember, { passive: true });
		return () => {
			window.removeEventListener("scroll", remember);
		};
	}, [season]);

	useTitleBar({
		title: "Pantheon",
		dropdown: {
			view: "pantheon",
			fields: [
				{
					key: "season",
					label: "Season",
					options: [
						{ key: "current", label: "Today" },
						...seasons.map((year) => ({ key: year, label: String(year) })),
					],
					value: season,
				},
			],
		},
	});

	// (A level nobody is on yet isn't drawn.)
	const shown = levels
		.map((level, index) => ({ level, index }))
		.filter(({ level }) => level.players.length > 0);
	if (shown.length === 0) {
		return <p>Nobody has made the Pantheon yet.</p>;
	}

	// How many rows of names there are, and of faces, each as big as its
	// level's: what they're sized to the window by (pantheon.scss).
	let rows = 0;
	let faces = 0;
	for (const { level, index } of shown) {
		const { length } = rowsOf(level, index, "wide");
		rows += length;
		faces += length * LEVELS[index]!.scale;
	}

	return (
		<div
			className="pantheon"
			style={
				{
					"--pantheon-levels": shown.length,
					"--pantheon-rows": rows,
					"--pantheon-faces": faces,
				} as CSSProperties
			}
		>
			{shown.map(({ level, index }) => (
				<LevelBlock
					key={level.name}
					level={level}
					index={index}
					season={season}
				/>
			))}
		</div>
	);
};

export default Pantheon;
