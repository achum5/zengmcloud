import clsx from "clsx";
import { memo, useLayoutEffect, useMemo, useRef, useState } from "react";
import { helpers } from "../util/helpers.ts";
import { displaySeed } from "../../common/college.ts";
import { useLocal } from "../util/local.ts";
import { ChampionshipBanner } from "../components/ChampionshipBanner.tsx";
import type { nationalParts } from "./Playoffs.tsx";

// THE COLLEGE LEVEL's national tournament as one bracket, the way it is
// printed: two regions down each side, each flowing in to the semifinals and
// the final in the middle. Where that doesn't fit (a phone), one region at a
// time, side by side in a strip a swipe moves along, with a small map of the
// whole bracket to show where you are.

type Parts = ReturnType<typeof nationalParts>;
type Series = NonNullable<Parts["regions"][number][number][number]>;
type Team = Series["home"];

// A place in a game: a school, or its opening game's two ("TEX/XAV").
type Slot = { team: Team; opening?: [Team, Team] } | undefined;
type Game = {
	slots: [Slot, Slot];
	gid?: number;
	// The slot that won, once played.
	winner?: 0 | 1;
};

// The pages of the strip, left to right: the two regions down the left side
// (bracket positions 0 and 1), the middle, the two down the right.
type Page = number | "middle";
const PAGES: Page[] = [0, 1, "middle", 2, 3];

// Narrower than this, a page at a time.
const FULL_MIN_WIDTH = 1000;

const gameOf = (series: Series | undefined): Game | undefined => {
	if (!series?.away) {
		return undefined;
	}
	const { home, away } = series;
	return {
		slots: [{ team: home }, { team: away }],
		gid: series.gids?.at(-1),
		winner: home.won === 1 ? 0 : away.won === 1 ? 1 : undefined,
	};
};

const winnerOf = (game: Game | undefined): Slot =>
	game?.winner !== undefined ? game.slots[game.winner] : undefined;

// A made game as the printed bracket has it: the upper game's winner on
// top (a round's matchups put the better seed first, as the pros' do).
const inBracketOrder = (game: Game, upper: Slot): Game =>
	upper && game.slots[1]?.team.tid === upper.team.tid
		? {
				...game,
				slots: [game.slots[1], game.slots[0]],
				winner:
					game.winner === undefined ? undefined : game.winner === 0 ? 1 : 0,
			}
		: game;

// A round's games: its own, and where a game isn't made yet (the next
// round is made once the one before it is over), whoever has won their way
// into it so far.
const nextRound = (
	round: (Series | undefined)[],
	before: (Game | undefined)[] | undefined,
) =>
	// (Array.from: a round not made yet is all holes.)
	Array.from(round, (series, i): Game | undefined => {
		const game = gameOf(series);
		if (!before) {
			return game;
		}
		const upper = winnerOf(before[2 * i]);
		return game
			? inBracketOrder(game, upper)
			: { slots: [upper, winnerOf(before[2 * i + 1])] };
	});

// A region's four rounds (8 games, 4, 2, 1), a school waiting on its
// opening game shown as that game's two.
const regionGames = (
	rounds: Parts["regions"][number],
	openings: Parts["openingFor"][number],
) => {
	const out: (Game | undefined)[][] = [];
	for (const round of rounds) {
		const games = nextRound(round, out.at(-1));
		if (out.length === 0) {
			for (const [i, game] of games.entries()) {
				const opening = openings[i];
				if (game && opening?.away) {
					for (const [j, slot] of game.slots.entries()) {
						if (slot?.team.pendingPlayIn) {
							game.slots[j] = {
								team: slot.team,
								opening: [opening.home, opening.away],
							};
						}
					}
				}
			}
		}
		out.push(games);
	}
	return out;
};

const TeamLine = ({
	game,
	i,
	season,
	userTid,
}: {
	game: Game | undefined;
	i: 0 | 1;
	season: number;
	userTid: number;
}) => {
	// (Before any early return, because it is a hook.)
	const { college } = useLocal(["college"]);
	const slot = game?.slots[i];
	if (!slot) {
		return <li className="border border-bottom-0" />;
	}
	const { team, opening } = slot;
	const won = game.winner === i;
	const lost = game.winner !== undefined && !won;
	const logo = team.imgURLSmall ?? team.imgURL;
	return (
		<li
			className={clsx("border border-bottom-0", {
				"fw-bold": won,
				"table-info": team.tid === userTid && !opening,
				"text-body-secondary": lost,
			})}
		>
			{opening ? null : (
				<div className="playoff-matchup-logo d-flex align-items-center justify-content-center flex-shrink-0">
					{logo ? (
						<img
							className="mw-100 mh-100"
							style={lost ? { opacity: 0.3 } : undefined}
							src={logo}
							alt=""
							decoding="async"
						/>
					) : null}
				</div>
			)}
			<span className="full-bracket-seed text-body-secondary">
				{displaySeed(team.seed, college)}
			</span>
			{opening ? (
				<span
					className="full-bracket-name full-bracket-opening"
					title={`Winner of ${opening[0].region} vs ${opening[1].region}`}
				>
					{opening[0].abbrev}/{opening[1].abbrev}
				</span>
			) : (
				<a
					className={clsx("full-bracket-name", {
						"text-body-secondary": lost,
					})}
					href={helpers.leagueUrl([
						"roster",
						`${team.abbrev}_${team.tid}`,
						season,
					])}
					title={team.region}
				>
					{team.abbrev}
				</a>
			)}
			{game.winner !== undefined && typeof team.pts === "number" ? (
				game.gid !== undefined ? (
					<a
						className="full-bracket-pts"
						href={helpers.leagueUrl([
							"game_log",
							`${team.abbrev}_${team.tid}`,
							season,
							game.gid,
						])}
					>
						{team.pts}
					</a>
				) : (
					<span className="full-bracket-pts">{team.pts}</span>
				)
			) : null}
		</li>
	);
};

const GameBox = ({
	game,
	season,
	userTid,
}: {
	game: Game | undefined;
	season: number;
	userTid: number;
}) => (
	<ul className="playoff-matchup full-bracket-game border-bottom">
		<TeamLine game={game} i={0} season={season} userTid={userTid} />
		<TeamLine game={game} i={1} season={season} userTid={userTid} />
	</ul>
);

// One region: its rounds as columns, inward from the side it is on.
const Region = memo(
	({
		games,
		name,
		right,
		season,
		userTid,
	}: {
		games: (Game | undefined)[][];
		// Shown over its last game (the whole bracket, not a page of it).
		name?: string;
		right: boolean;
		season: number;
		userTid: number;
	}) => (
		<div className={clsx("full-bracket-region", { right })}>
			{games.map((round, r) => (
				<div className="full-bracket-round" key={r}>
					{round.map((game, i) => (
						<div className="full-bracket-slot" key={i}>
							<div className="position-relative">
								{name !== undefined && r === games.length - 1 ? (
									<div className="full-bracket-region-name">{name}</div>
								) : null}
								<GameBox game={game} season={season} userTid={userTid} />
							</div>
						</div>
					))}
				</div>
			))}
		</div>
	),
);

// The middle: the left side's semifinal, the final (and the champion), the
// right side's.
const Middle = memo(
	({
		games,
		season,
		userTid,
	}: {
		games: [Game | undefined, Game | undefined, Game | undefined];
		season: number;
		userTid: number;
	}) => {
		const [left, final, right] = games;
		const champion = winnerOf(final)?.team;
		return (
			<div className="full-bracket-middle">
				{[left, final, right].map((game, i) => (
					<div className="full-bracket-slot" key={i}>
						<div className="position-relative">
							<GameBox game={game} season={season} userTid={userTid} />
							{i === 1 && champion ? (
								<a
									className="full-bracket-champion"
									href={helpers.leagueUrl([
										"roster",
										`${champion.abbrev}_${champion.tid}`,
										season,
									])}
									title={champion.region}
								>
									<ChampionshipBanner hideText season={season} t={champion} />
								</a>
							) : null}
						</div>
					</div>
				))}
			</div>
		);
	},
);

// The whole bracket, small: the shown page lit up, a tap on a part goes
// there.
const MAP_W = 100;
const MAP_H = 44;
const quadrantPath = (x: number, y: number, right: boolean) => {
	// Four lines in, two, one, out toward the middle.
	const X = (dx: number) => (right ? MAP_W - x - dx : x + dx);
	const h = (x0: number, x1: number, yy: number) =>
		`M${X(x0)} ${y + yy}H${X(x1)}`;
	const v = (xx: number, y0: number, y1: number) =>
		`M${X(xx)} ${y + y0}V${y + y1}`;
	return [
		h(0, 12, 2.5),
		h(0, 12, 7.5),
		h(0, 12, 12.5),
		h(0, 12, 17.5),
		v(12, 2.5, 7.5),
		v(12, 12.5, 17.5),
		h(12, 24, 5),
		h(12, 24, 15),
		v(24, 5, 15),
		h(24, 36, 10),
	].join("");
};
const MAP_PARTS: Record<
	string,
	{ box: [number, number, number, number]; d: string }
> = {
	0: { box: [0, 0, 40, 20], d: quadrantPath(1, 0, false) },
	1: { box: [0, 24, 40, 20], d: quadrantPath(1, 24, false) },
	2: { box: [60, 0, 40, 20], d: quadrantPath(1, 0, true) },
	3: { box: [60, 24, 40, 20], d: quadrantPath(1, 24, true) },
	middle: {
		box: [40, 12, 20, 20],
		d: "M43 22H48M52 22H57M48 18H52V26H48Z",
	},
};

const BracketMap = ({
	go,
	names,
	shown,
}: {
	go: (page: number) => void;
	names: string[];
	shown: number;
}) => (
	<svg
		className="full-bracket-map flex-shrink-0"
		viewBox={`-1 -1 ${MAP_W + 2} ${MAP_H + 2}`}
		width={(MAP_W + 2) * 1.2}
		height={(MAP_H + 2) * 1.2}
	>
		{PAGES.map((page, i) => {
			const { box, d } = MAP_PARTS[page]!;
			const active = i === shown;
			return (
				<g
					key={page}
					className={clsx("full-bracket-map-part", { active })}
					role="button"
					aria-label={names[i]}
					onClick={() => {
						go(i);
					}}
				>
					<title>{names[i]}</title>
					<rect x={box[0]} y={box[1]} width={box[2]} height={box[3]} rx={2} />
					<path d={d} />
				</g>
			);
		})}
	</svg>
);

// The pages laid out as the map is, a page a cell: the left side's two
// regions down the first column, the middle in the second (both rows: the
// row it was come to from, so across goes on along that row), the right
// side's two down the third. A swipe moves a cell: down from the top region
// of a side to the one under it, across to the middle and on to the other
// side. (The browser's own scrolling, snapped a cell at a time: smooth.)
const cellOf = (page: Page): [number, number | undefined] =>
	page === "middle" ? [1, undefined] : [page < 2 ? 0 : 2, page % 2];
const pageAt = (column: number, row: number): Page =>
	column === 1 ? "middle" : (column === 0 ? 0 : 2) + row;

// Which page is showing, and the way to another. (`mode`, `height`: put
// back where it was whenever the grid comes to be shown or is resized.)
const usePager = (start: number, mode: string, height: number | undefined) => {
	const ref = useRef<HTMLDivElement>(null);
	const [shown, setShown] = useState(start);
	const shownRef = useRef(start);
	shownRef.current = shown;
	const rowRef = useRef(0);
	useLayoutEffect(() => {
		const track = ref.current;
		if (track && height !== undefined) {
			const [column, row = rowRef.current] = cellOf(PAGES[shownRef.current]!);
			track.scrollLeft = column * track.clientWidth;
			track.scrollTop = row * track.clientHeight;
		}
	}, [mode, height]);
	const onScroll = () => {
		const track = ref.current;
		if (track && track.clientWidth > 0 && track.clientHeight > 0) {
			const column = Math.round(track.scrollLeft / track.clientWidth);
			const row = Math.round(track.scrollTop / track.clientHeight);
			rowRef.current = row;
			setShown(PAGES.indexOf(pageAt(column, row)));
		}
	};
	const go = (page: number) => {
		const track = ref.current;
		if (track) {
			const [column, row = rowRef.current] = cellOf(PAGES[page]!);
			track.scrollTo({
				left: column * track.clientWidth,
				top: row * track.clientHeight,
				behavior: "smooth",
			});
		}
	};
	return { go, onScroll, ref, shown };
};

export const FullBracket = ({
	parts,
	season,
	semifinalsName,
	userTid,
}: {
	parts: Parts;
	season: number;
	semifinalsName: string;
	userTid: number;
}) => {
	const { regionNames, regionsDown, regions, openingFor, semifinals } = parts;

	// Each bracket position's region, its games, and the middle's.
	const { byPosition, middle } = useMemo(() => {
		const byPosition = regionsDown.map((region) =>
			regionGames(regions[region]!, openingFor[region]!),
		);
		const eliteEight = byPosition.map((games) => games.at(-1)?.[0]);
		const semis = nextRound(semifinals[0]!, eliteEight);
		const [final] = nextRound(semifinals[1]!, semis);
		return {
			byPosition,
			middle: [semis[0], final, semis[1]] as [
				Game | undefined,
				Game | undefined,
				Game | undefined,
			],
		};
	}, [regions, regionsDown, openingFor, semifinals]);

	const names = PAGES.map((page) =>
		page === "middle"
			? semifinalsName
			: (regionNames[regionsDown[page]!] ?? ""),
	);

	// Where to start: the middle once the regions are decided, else your
	// school's region. (Only on the way in: not moved by a game ending.)
	const [start] = useState(() => {
		if (byPosition.every((games) => winnerOf(games.at(-1)?.[0]))) {
			return PAGES.indexOf("middle");
		}
		const mine = byPosition.findIndex((games) =>
			games[0]?.some((game) =>
				game?.slots.some(
					(slot) =>
						slot?.team.tid === userTid ||
						slot?.opening?.some((t) => t.tid === userTid),
				),
			),
		);
		return Math.max(0, PAGES.indexOf(mine));
	});

	// Whole or a page at a time, by the room there is.
	const wrapper = useRef<HTMLDivElement>(null);
	const [width, setWidth] = useState<number | undefined>();
	useLayoutEffect(() => {
		const div = wrapper.current;
		if (!div) {
			return;
		}
		setWidth(div.clientWidth);
		const observer = new ResizeObserver(() => {
			setWidth(div.clientWidth);
		});
		observer.observe(div);
		return () => {
			observer.disconnect();
		};
	}, []);
	const whole = width !== undefined && width >= FULL_MIN_WIDTH;

	// A cell's height: a region's.
	const grid = useRef<HTMLDivElement>(null);
	const [height, setHeight] = useState<number | undefined>();
	const paged = width !== undefined && !whole;
	useLayoutEffect(() => {
		const div = grid.current;
		if (!div) {
			setHeight(undefined);
			return;
		}
		const measure = () => {
			setHeight(div.offsetHeight / 2);
		};
		measure();
		const observer = new ResizeObserver(measure);
		observer.observe(div);
		return () => {
			observer.disconnect();
		};
	}, [paged]);

	const pager = usePager(
		start,
		width === undefined ? "none" : whole ? "whole" : "pages",
		height,
	);

	const regionAt = (position: number, named: boolean) => (
		<Region
			games={byPosition[position]!}
			name={named ? regionNames[regionsDown[position]!] : undefined}
			right={position >= 2}
			season={season}
			userTid={userTid}
		/>
	);
	const middleShown = (
		<Middle games={middle} season={season} userTid={userTid} />
	);

	return (
		<div ref={wrapper} className="mb-3">
			{width === undefined ? null : whole ? (
				<div className="full-bracket">
					<div className="full-bracket-side">
						{regionAt(0, true)}
						{regionAt(1, true)}
					</div>
					{middleShown}
					<div className="full-bracket-side">
						{regionAt(2, true)}
						{regionAt(3, true)}
					</div>
				</div>
			) : (
				<>
					<div className="d-flex align-items-center gap-2 mb-2">
						<BracketMap go={pager.go} names={names} shown={pager.shown} />
						<span className="fs-5">{names[pager.shown]}</span>
					</div>
					<div
						className="full-bracket-track"
						ref={pager.ref}
						onScroll={pager.onScroll}
						style={{ height }}
					>
						<div className="full-bracket-grid" ref={grid}>
							{([0, 1, 2, 3] as const).map((position) => {
								const [column, row] = cellOf(position);
								return (
									<div
										className="full-bracket-page"
										key={position}
										style={{ gridColumn: column + 1, gridRow: row! + 1 }}
									>
										{regionAt(position, false)}
									</div>
								);
							})}
							<div className="full-bracket-page-middle">
								<div className="full-bracket-snap" />
								<div className="full-bracket-snap" style={{ top: "50%" }} />
								<div className="full-bracket-pinned">{middleShown}</div>
							</div>
						</div>
					</div>
				</>
			)}
		</div>
	);
};
