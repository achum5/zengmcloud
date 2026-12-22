import type { ReactNode } from "react";
import type { CourtArt, CourtLettering } from "../../../../common/courtArt.ts";
import type { CourtMarks } from "../../../../common/courtMarks.ts";
import { COURT_H, COURT_W } from "../courtSpots.ts";
import { areaPath, byLanes, lessLanes } from "./areas.ts";
import { letterPath } from "./letters.ts";
import { type Drawing, MOTIFS } from "./motifs.ts";
import { SKYLINES } from "./skylines.data.ts";

// A FLOOR'S ART AND ITS LETTERING, for the floor's drawing (see LiveCourt):
// a chunk of its own, fetched for a floor that has any (see useCourtArt).

const drawn = new Map<string, Drawing>();
const drawing = (a: CourtArt): Drawing | undefined => {
	const size = Math.min(3, Math.max(0.3, a.size ?? 1));
	if (a.motif === "logo") {
		return undefined;
	}
	if (a.motif === "skyline") {
		const d = a.city === undefined ? undefined : SKYLINES[a.city];
		return d ? { shapes: [{ d }] } : undefined;
	}
	// (Worked out once each: a handful a session.)
	const key = `${a.motif} ${size}`;
	let had = drawn.get(key);
	if (!had) {
		had = MOTIFS[a.motif]?.(size);
		if (had) {
			if (drawn.size > 30) {
				drawn.clear();
			}
			drawn.set(key, had);
		}
	}
	return had;
};

// Each piece of art, cut to the part of the floor it goes on.
export const FloorArt = ({
	art,
	marks,
	uid,
	logo,
	trimmed,
	circled,
}: {
	art: CourtArt[];
	marks: CourtMarks;
	uid: string;
	// The team's, for one stained into the wood.
	logo: string | undefined;
	// Its lanes have a trim, its center circle is painted: left clear.
	trimmed: boolean;
	circled: boolean;
}): ReactNode =>
	art.map((a, i) => {
		const id = `${uid}-art${i}-${a.area ?? "court"}`;
		const area = areaPath(a.area ?? "court", marks, trimmed);
		const opacity = Math.min(1, Math.max(0, a.opacity ?? 1));
		const clip = (d: string) => (
			<clipPath id={id}>
				<path d={d} clipRule="evenodd" />
			</clipPath>
		);
		if (a.motif === "logo") {
			if (!logo) {
				return null;
			}
			const cut =
				lessLanes(area, marks) + (circled ? areaPath("circle", marks) : "");
			const side = 58 * (a.size ?? 1);
			return (
				<g key={i}>
					{clip(cut)}
					<filter id={`${id}-f`} colorInterpolationFilters="sRGB">
						{/* (As dark a stain as the logo is dark there: see
						    stainOf.) */}
						<feColorMatrix
							type="matrix"
							values="0 0 0 0 0  0 0 0 0 0  0 0 0 0 0  -0.255 -0.501 -0.097 1 0"
							result="a"
						/>
						<feFlood floodColor={a.color} />
						<feComposite in2="a" operator="in" />
					</filter>
					<g clipPath={`url(#${id})`}>
						<g filter={`url(#${id}-f)`}>
							<image
								data-stain={a.color}
								data-clip={cut}
								href={logo}
								x={COURT_W / 2 - side / 2}
								y={COURT_H / 2 - side / 2}
								width={side}
								height={side}
								opacity={opacity}
							/>
						</g>
					</g>
				</g>
			);
		}
		const it = drawing(a);
		if (!it) {
			return null;
		}
		const shapes = it.shapes.map((s, k) => {
			// (A contour the floor has none of, at this size.)
			if (!s.d) {
				return null;
			}
			const fade = `${id}-g${k}`;
			return (
				<g key={k}>
					{s.fade ? (
						"r" in s.fade ? (
							<radialGradient
								id={fade}
								gradientUnits="userSpaceOnUse"
								cx={COURT_W / 2}
								cy={COURT_H / 2}
								r={s.fade.r}
							>
								<stop offset="0.15" stopColor={a.color} />
								<stop offset="1" stopColor={a.color} stopOpacity={0} />
							</radialGradient>
						) : (
							<linearGradient
								id={fade}
								gradientUnits="userSpaceOnUse"
								{...s.fade}
							>
								<stop offset="0" stopColor={a.color} />
								<stop offset="1" stopColor={a.color} stopOpacity={0} />
							</linearGradient>
						)
					) : null}
					<path
						d={
							a.area === "lane" || a.area === "top" ? byLanes(s.d, marks) : s.d
						}
						{...(s.w === undefined
							? {
									fill: s.fade ? `url(#${fade})` : a.color,
									fillRule: s.one ? ("nonzero" as const) : ("evenodd" as const),
								}
							: {
									fill: "none",
									stroke: a.color,
									strokeWidth: s.w,
									strokeLinecap: "round" as const,
									strokeLinejoin: "round" as const,
								})}
						opacity={(s.o ?? 1) * opacity}
					/>
				</g>
			);
		});
		// (Each half of the floor its own, where the two would cross.)
		const half = it.half ? (
			<g clipPath={`url(#${id}-h)`}>
				<clipPath id={`${id}-h`}>
					<path d={`M-20 -20H${COURT_W / 2}V${COURT_H + 20}H-20Z`} />
				</clipPath>
				{shapes}
			</g>
		) : (
			shapes
		);
		return (
			<g key={i}>
				{clip(area)}
				<g clipPath={`url(#${id})`}>
					{a.motif === "skyline" ? (
						<g
							transform={`translate(${COURT_W / 2} ${COURT_H}) scale(${0.1 * (a.size ?? 1)}) translate(-470 0)`}
						>
							{shapes}
						</g>
					) : (
						half
					)}
					{it.mirror ? (
						<g transform={`translate(${COURT_W} 0) scale(-1 1)`}>{half}</g>
					) : null}
				</g>
			</g>
		);
	});

// How high a word's capitals can be, so wide.
export const letterHeight = (
	lettering: CourtLettering,
	text: string,
	high: number,
	widest: number,
) =>
	letterPath(lettering, text, high, widest)?.h ??
	Math.min(high, (widest / Math.max(1, text.length)) * 0.9);

// Text in one of the drawn letterings, its middle at 0, 0 - or nothing, if
// it has not all its letters.
export const FloorLetters = ({
	lettering,
	text,
	high,
	widest,
	fill,
	edge,
	fallback,
}: {
	lettering: CourtLettering;
	text: string;
	high: number;
	widest: number;
	fill: string;
	// A line round each letter.
	edge?: string;
	fallback: ReactNode;
}): ReactNode => {
	const set = letterPath(lettering, text, high, widest);
	if (!set) {
		return fallback;
	}
	const letters = set.parts.map((d, i) => (
		<path
			key={i}
			d={d}
			transform={`translate(${set.at[i]![0]} ${set.at[i]![1]})`}
		/>
	));
	return (
		<g transform={`scale(${set.scale[0]} ${set.scale[1]})`}>
			{edge ? (
				<g
					fill={edge}
					stroke={edge}
					strokeWidth={0.62 / set.scale[1]}
					strokeLinejoin="round"
				>
					{letters}
				</g>
			) : null}
			<g fill={fill}>{letters}</g>
		</g>
	);
};
