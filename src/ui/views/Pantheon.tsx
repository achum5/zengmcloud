import clsx from "clsx";
import { Fragment, useLayoutEffect } from "react";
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
// An empty seat, and a player with no picture.
const Nobody = () => (
	<svg viewBox="0 0 400 600" aria-hidden="true">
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

// Where the top level's rows end: 1, 2, 4 and 5 across with room, 1, 2, 3, 3
// and 3 without. The other levels are as wide as their rows.
const TOP_ROWS = {
	wide: new Set([1, 3, 7]),
	narrow: new Set([1, 3, 6, 9]),
};

const LevelBlock = ({
	level,
	index,
	season,
}: {
	level: Level;
	index: number;
	season: Props["season"];
}) => (
	<section className={`pantheon-level pantheon-level-${index}`}>
		<div className="pantheon-level-head">
			<b>{level.name}</b>
			<span title={`${level.points} points or more`}>{level.points}+</span>
		</div>
		<div className="pantheon-seats">
			{Array.from({ length: level.seats }, (_, i) => {
				const p = level.players[i];
				return (
					<Fragment key={p ? `p${p.pid}` : i}>
						{p ? (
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
						) : (
							<div className="pantheon-seat pantheon-empty">
								<div className="pantheon-face">
									<Nobody />
								</div>
							</div>
						)}
						{index === 0 && TOP_ROWS.wide.has(i + 1) ? (
							<div className="pantheon-break pantheon-break-wide" />
						) : null}
						{index === 0 && TOP_ROWS.narrow.has(i + 1) ? (
							<div className="pantheon-break pantheon-break-narrow" />
						) : null}
					</Fragment>
				);
			})}
		</div>
	</section>
);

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

	return (
		<div className="pantheon">
			{levels.map((level, i) => (
				<LevelBlock key={level.name} level={level} index={i} season={season} />
			))}
		</div>
	);
};

export default Pantheon;
