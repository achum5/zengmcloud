// THE FLOOR AND THE BASKET a team's shots are drawn on (see ShotChart), in
// its colors, its logo in the lane - every line where shotView.ts's camera
// has it. Drawn once: nothing here changes as shots go in.

import { memo, useId } from "react";
import {
	type CourtMarks,
	cornerLength,
} from "../../../../common/courtMarks.ts";
import { useLogoOnColor } from "../../../util/logoOnColor.ts";
import { mix } from "../field3d/color.ts";
import {
	arcOn,
	COURT_WIDTH,
	FLOOR_DEPTH,
	FLOOR_SQUASH,
	pathOf,
	type Point,
	project,
	projectBasket,
	RIM,
	VIEW,
} from "./shotView.ts";

const MID = COURT_WIDTH / 2;
const LANE_LENGTH = 19;
// The mark up each sideline, feet from the baseline (a pro floor's).
const SIDE_MARK = 28;
// How much of the team's color the lane has (.shot-paint).
const PAINT = 0.5;

const line = (from: Point, to: Point) => pathOf([from, to]);

const Lines = ({ marks }: { marks: CourtMarks }) => {
	const lane = marks.laneHalf;
	const corner = cornerLength(marks, RIM);
	const turn = (Math.acos(marks.corner / marks.arc) * 180) / Math.PI;
	const arc = [
		project(MID + marks.corner, 0),
		project(MID + marks.corner, corner),
		...arcOn(MID, RIM, marks.arc, turn, 180 - turn),
		project(MID - marks.corner, corner),
		project(MID - marks.corner, 0),
	];
	// The marks up the lane that the spaces past the block end at.
	const ticks = marks.laneSpaces.map(([, to]) => to).filter((to) => to > 8);
	return (
		<>
			<path className="shot-inside" d={pathOf(arc, true)} />
			<path
				className="shot-paint"
				d={pathOf(
					[
						project(MID - lane, 0),
						project(MID + lane, 0),
						project(MID + lane, LANE_LENGTH),
						project(MID - lane, LANE_LENGTH),
					],
					true,
				)}
			/>
			<g className="shot-lines">
				<path
					d={pathOf([
						project(0, FLOOR_DEPTH),
						project(0, 0),
						project(COURT_WIDTH, 0),
						project(COURT_WIDTH, FLOOR_DEPTH),
					])}
				/>
				<path d={pathOf(arc)} />
				<path d={pathOf(arcOn(MID, LANE_LENGTH, 6, 0, 180))} />
				<path
					d={pathOf(arcOn(MID, LANE_LENGTH, 6, 180, 360))}
					strokeDasharray="1.1 1.1"
					opacity={0.6}
				/>
				<path d={pathOf(arcOn(MID, RIM, 4, 0, 180))} opacity={0.6} />
				{([-1, 1] as const).map((side) => {
					const at = (out: number, depth: number) =>
						project(MID + side * (lane + out), depth);
					return (
						<g key={side}>
							<path d={pathOf([at(0, 7), at(0.8, 7), at(0.8, 8), at(0, 8)])} />
							{ticks.map((depth) => (
								<path key={depth} d={line(at(0, depth), at(0.8, depth))} />
							))}
							{marks.college ? null : (
								<path
									d={line(
										project(MID + side * MID, SIDE_MARK),
										project(MID + side * (MID - 3), SIDE_MARK),
									)}
								/>
							)}
						</g>
					);
				})}
			</g>
		</>
	);
};

// ---- the basket

const box = (
	half: number,
	depth: number,
	from: number,
	to: number,
	topHalf = half,
	topDepth = depth,
) =>
	pathOf(
		[
			projectBasket(-half, depth, from),
			projectBasket(half, depth, from),
			projectBasket(topHalf, topDepth, to),
			projectBasket(-topHalf, topDepth, to),
		],
		true,
	);

const RIM_UP = 10;
// The front of the stand, back of the baseline.
const STAND = -1.3;
const BOARD = { depth: 4, half: 3, from: 9.5, to: 13 };
// The net: cords round the rim, crossing on the way down as it narrows.
const CORDS = 10;
const NET = [
	{ r: 0.75, up: RIM_UP },
	{ r: 0.62, up: 9.55 },
	{ r: 0.5, up: 9.1 },
	{ r: 0.42, up: 8.65 },
	{ r: 0.4, up: 8.25 },
];
const knot = (i: number, row: number): Point => {
	const { r, up } = NET[row]!;
	const a = ((i + (row % 2) / 2) / CORDS) * Math.PI * 2;
	return projectBasket(r * Math.cos(a), RIM + r * Math.sin(a), up);
};
const netPath = (() => {
	let d = "";
	for (let i = 0; i < CORDS; i++) {
		// Each cord zigzags down one way, and its neighbor's the other.
		d += pathOf(NET.map((_, row) => knot(i, row)));
		d += pathOf(NET.map((_, row) => knot(row % 2 ? i - 1 : i, row)));
	}
	return d;
})();
const hoop = (from: number, to: number) => {
	const out: Point[] = [];
	for (let i = 0; i <= 24; i++) {
		const a = ((from + ((to - from) * i) / 24) * Math.PI) / 180;
		out.push(
			projectBasket(0.78 * Math.cos(a), RIM + 0.78 * Math.sin(a), RIM_UP),
		);
	}
	return pathOf(out);
};

const Basket = ({ shadow }: { shadow: string }) => {
	const [, foot] = projectBasket(0, STAND, 0);
	return (
		<g className="shot-basket">
			<ellipse
				cx={0}
				cy={foot - 1.9}
				rx={10.5}
				ry={4.6}
				fill={`url(#${shadow})`}
			/>
			{/* The stand: its top, its padded front, and the arm out to the
			board. */}
			<path
				className="shot-basket-top"
				d={box(3.1, STAND, 4.4, 4.4, 2.7, STAND - 1.8)}
			/>
			<path className="shot-basket-side" d={box(3.1, STAND, 0, 4.4)} />
			<path className="shot-basket-pad" d={box(2.5, STAND, 0.5, 3.9)} />
			<path className="shot-basket-side" d={box(2.5, STAND, 0.5, 1.4)} />
			<path
				className="shot-basket-side"
				d={box(1.5, STAND, 4.4, 12.2, 0.9, BOARD.depth)}
			/>
			<path
				className="shot-basket-arm"
				d={box(0.8, STAND, 4.4, 12.2, 0.5, BOARD.depth)}
			/>
			{/* The board. */}
			<path
				className="shot-glass"
				d={box(BOARD.half, BOARD.depth, BOARD.from, BOARD.to)}
			/>
			<path
				className="shot-glass-square"
				d={box(1, BOARD.depth, RIM_UP, 11.5)}
			/>
			<path
				className="shot-basket-pad"
				d={box(BOARD.half + 0.1, BOARD.depth, BOARD.from - 0.2, 9.75)}
			/>
			{/* The rim, its net hung from it: its back, the net, its front. */}
			<path
				className="shot-rim-plate"
				d={pathOf(
					[
						projectBasket(-0.45, BOARD.depth, RIM_UP + 0.35),
						projectBasket(0.45, BOARD.depth, RIM_UP + 0.35),
						projectBasket(0.35, RIM - 0.7, RIM_UP),
						projectBasket(-0.35, RIM - 0.7, RIM_UP),
					],
					true,
				)}
			/>
			<path className="shot-rim" d={hoop(180, 360)} />
			<path className="shot-net" d={netPath} />
			<path className="shot-rim" d={hoop(0, 180)} />
		</g>
	);
};

export const ShotCourt = memo(
	({
		color,
		logo,
		marks,
	}: {
		color: string;
		logo?: string;
		marks: CourtMarks;
	}) => {
		const id = useId();
		const fade = `${id}-fade`;
		const mask = `${id}-floor`;
		const shadow = `${id}-shadow`;
		const shownLogo = useLogoOnColor(
			logo,
			mix(window.getTheme() === "dark" ? "#212529" : "#ffffff", color, PAINT),
		);
		const [cx, cy] = project(MID, 12.6);
		const size = marks.laneHalf * 1.15;
		return (
			<>
				<defs>
					<linearGradient
						id={fade}
						gradientUnits="userSpaceOnUse"
						x1={0}
						x2={0}
						y1={project(MID, FLOOR_DEPTH - 6)[1]}
						y2={project(MID, FLOOR_DEPTH)[1]}
					>
						<stop offset={0} stopColor="#fff" />
						<stop offset={1} stopColor="#fff" stopOpacity={0} />
					</linearGradient>
					<mask
						id={mask}
						maskUnits="userSpaceOnUse"
						x={VIEW.x}
						y={VIEW.y}
						width={VIEW.w}
						height={VIEW.h}
					>
						<rect
							x={VIEW.x}
							y={VIEW.y}
							width={VIEW.w}
							height={VIEW.h}
							fill={`url(#${fade})`}
						/>
					</mask>
					<radialGradient id={shadow}>
						<stop offset={0} stopColor="#000" stopOpacity={0.42} />
						<stop offset={0.55} stopColor="#000" stopOpacity={0.16} />
						<stop offset={1} stopColor="#000" stopOpacity={0} />
					</radialGradient>
				</defs>
				<g mask={`url(#${mask})`}>
					<Lines marks={marks} />
				</g>
				{shownLogo ? (
					<image
						href={shownLogo}
						x={-size / 2}
						y={-size / 2}
						width={size}
						height={size}
						transform={`matrix(1 0 0 ${FLOOR_SQUASH} ${cx} ${cy})`}
					/>
				) : null}
				<Basket shadow={shadow} />
			</>
		);
	},
);
